/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.hadoop.gcsio.hermetic;

import static com.google.common.base.Preconditions.checkNotNull;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.api.client.googleapis.json.GoogleJsonError;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.json.GenericJson;
import com.google.api.client.json.Json;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.services.storage.model.Bucket;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.hadoop.gcsio.hermetic.HermeticGcsStore.StoreException;
import com.google.cloud.hadoop.gcsio.hermetic.HermeticGcsStore.StoredObject;
import com.google.common.collect.ImmutableList;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;
import javax.annotation.Nullable;

/**
 * In-process {@link HttpTransport} implementing core GCS JSON API v1 routes over a {@link
 * HermeticGcsStore}: buckets CRUD, object metadata & ranged media reads, multipart/simple uploads,
 * and precondition-enforced object deletes.
 */
public final class HermeticHttpTransport extends HttpTransport {

  private static final GsonFactory JSON_FACTORY = GsonFactory.getDefaultInstance();
  private static final Pattern RANGE_PATTERN = Pattern.compile("bytes=(\\d+)-(\\d*)");
  private static final Pattern BUCKET_PATH = Pattern.compile("^/storage/v1/b/([^/]+)$");
  private static final Pattern OBJECT_PATH =
      Pattern.compile("^/(?:download/)?storage/v1/b/([^/]+)/o/(.+)$");
  private static final Pattern UPLOAD_PATH = Pattern.compile("^/upload/storage/v1/b/([^/]+)/o$");

  private final HermeticGcsStore store;

  public HermeticHttpTransport(HermeticGcsStore store) {
    this.store = checkNotNull(store, "store must not be null");
  }

  @Override
  protected LowLevelHttpRequest buildRequest(String method, String url) {
    return new DispatchingRequest(method, url);
  }

  private LowLevelHttpResponse dispatch(
      String method, String url, Map<String, String> headers, byte[] body) throws IOException {
    URI uri = URI.create(url);
    String path = uri.getRawPath();
    Map<String, String> query = parseQuery(uri.getRawQuery());

    try {
      if ("POST".equals(method) && "/storage/v1/b".equals(path)) {
        byte[] jsonBody = maybeGunzip(body, headers.get("content-encoding"));
        Bucket req = JSON_FACTORY.fromString(new String(jsonBody, UTF_8), Bucket.class);
        boolean hns =
            req.getHierarchicalNamespace() != null
                && Boolean.TRUE.equals(req.getHierarchicalNamespace().getEnabled());
        return jsonResponse(200, store.createBucket(req.getName(), hns).toBucketModel());
      }

      Matcher bucketMatcher = BUCKET_PATH.matcher(path);
      if (bucketMatcher.matches()) {
        String bucket = decode(bucketMatcher.group(1));
        if ("GET".equals(method)) {
          return jsonResponse(200, store.getBucket(bucket).toBucketModel());
        }
        if ("DELETE".equals(method)) {
          store.deleteBucket(bucket);
          return new MockLowLevelHttpResponse().setStatusCode(204);
        }
      }

      Matcher uploadMatcher = UPLOAD_PATH.matcher(path);
      if ("POST".equals(method) && uploadMatcher.matches()) {
        return handleUpload(decode(uploadMatcher.group(1)), query, headers, body);
      }

      Matcher objectMatcher = OBJECT_PATH.matcher(path);
      if (objectMatcher.matches()) {
        String bucket = decode(objectMatcher.group(1));
        String object = decode(objectMatcher.group(2));
        if ("GET".equals(method)) {
          StoredObject stored = store.getObject(bucket, object);
          return "media".equals(query.get("alt"))
              ? buildMediaResponse(stored, headers.get("range"))
              : jsonResponse(200, stored.toStorageObject());
        }
        if ("DELETE".equals(method)) {
          store.deleteObject(
              bucket,
              object,
              parseLongOrNull(query.get("ifGenerationMatch")),
              parseLongOrNull(query.get("ifMetagenerationMatch")));
          return new MockLowLevelHttpResponse().setStatusCode(204);
        }
      }

      throw new UnsupportedOperationException("Unsupported route: " + method + " " + path);
    } catch (StoreException e) {
      return errorResponse(e.getStatusCode(), e.getReason(), e.getMessage());
    }
  }

  private LowLevelHttpResponse handleUpload(
      String bucket, Map<String, String> query, Map<String, String> headers, byte[] body)
      throws IOException {
    Long ifGenMatch = parseLongOrNull(query.get("ifGenerationMatch"));
    Long ifMetaMatch = parseLongOrNull(query.get("ifMetagenerationMatch"));
    String uploadType = query.get("uploadType");

    if ("multipart".equals(uploadType)) {
      String contentType = headers.getOrDefault("content-type", "");
      String boundary = extractBoundary(contentType);
      byte[][] parts = splitMultipart(body, boundary);
      StorageObject meta =
          JSON_FACTORY.fromString(new String(parts[0], UTF_8), StorageObject.class);
      String name = meta.getName() != null ? meta.getName() : query.get("name");
      StoredObject stored =
          store.putObject(
              bucket,
              name,
              parts[1],
              meta.getContentType(),
              meta.getContentEncoding(),
              meta.getMetadata(),
              ifGenMatch,
              ifMetaMatch);
      return jsonResponse(200, stored.toStorageObject());
    }
    if ("media".equals(uploadType)) {
      String name = query.get("name");
      StoredObject stored =
          store.putObject(
              bucket,
              name,
              body,
              headers.get("content-type"),
              headers.get("content-encoding"),
              /* metadata= */ null,
              ifGenMatch,
              ifMetaMatch);
      return jsonResponse(200, stored.toStorageObject());
    }
    throw new UnsupportedOperationException("Unsupported uploadType: " + uploadType);
  }

  private static byte[] maybeGunzip(byte[] body, @Nullable String contentEncoding)
      throws IOException {
    if (body.length == 0
        || contentEncoding == null
        || !"gzip".equalsIgnoreCase(contentEncoding.trim())) {
      return body;
    }
    try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(body))) {
      return gzip.readAllBytes();
    }
  }

  private static LowLevelHttpResponse buildMediaResponse(
      StoredObject stored, @Nullable String rangeHeader) throws IOException {
    byte[] data = stored.contentCopy();
    int total = data.length;
    if (rangeHeader != null) {
      Matcher matcher = RANGE_PATTERN.matcher(rangeHeader.trim());
      if (matcher.matches()) {
        long startLong = Long.parseLong(matcher.group(1));
        long endLong = matcher.group(2).isEmpty() ? total - 1L : Long.parseLong(matcher.group(2));
        if (total == 0 || startLong >= total || endLong < startLong) {
          return errorResponse(
              416, "requestedRangeNotSatisfiable", "Invalid range: " + rangeHeader);
        }
        int start = (int) startLong;
        int end = (int) Math.min(endLong, total - 1L);
        byte[] slice = Arrays.copyOfRange(data, start, end + 1);
        return new MockLowLevelHttpResponse()
            .setStatusCode(206)
            .setContentType(stored.contentType())
            .setContent(slice)
            .addHeader("Content-Length", String.valueOf(slice.length))
            .addHeader("Content-Range", "bytes " + start + "-" + end + "/" + total)
            .addHeader("x-goog-generation", String.valueOf(stored.generation()))
            .addHeader("x-goog-metageneration", String.valueOf(stored.metageneration()));
      }
    }
    MockLowLevelHttpResponse resp =
        new MockLowLevelHttpResponse()
            .setStatusCode(200)
            .setContentType(stored.contentType())
            .setContent(data)
            .addHeader("Content-Length", String.valueOf(total))
            .addHeader("x-goog-generation", String.valueOf(stored.generation()))
            .addHeader("x-goog-metageneration", String.valueOf(stored.metageneration()));
    if (stored.contentEncoding() != null) {
      resp.addHeader("Content-Encoding", stored.contentEncoding());
    }
    return resp;
  }

  private static String extractBoundary(String contentType) {
    for (String token : contentType.split(";")) {
      String trimmed = token.trim();
      if (trimmed.toLowerCase(Locale.ROOT).startsWith("boundary=")) {
        String value = trimmed.substring("boundary=".length()).trim();
        return value.startsWith("\"") && value.endsWith("\"")
            ? value.substring(1, value.length() - 1)
            : value;
      }
    }
    throw new IllegalArgumentException("Missing multipart boundary in: " + contentType);
  }

  private static byte[][] splitMultipart(byte[] body, String boundary) {
    String raw = new String(body, ISO_8859_1);
    String delimiter = "--" + boundary;
    int first = raw.indexOf(delimiter);
    int second = raw.indexOf(delimiter, first + delimiter.length());
    int end = raw.indexOf(delimiter + "--", second + delimiter.length());
    if (first < 0 || second < 0 || end < 0) {
      throw new IllegalArgumentException("Malformed multipart body for boundary " + boundary);
    }
    byte[] part1 = extractPartBody(raw.substring(first + delimiter.length(), second));
    byte[] part2 = extractPartBody(raw.substring(second + delimiter.length(), end));
    return new byte[][] {part1, part2};
  }

  private static byte[] extractPartBody(String part) {
    int sep = part.indexOf("\r\n\r\n");
    int sepLen = 4;
    if (sep < 0) {
      sep = part.indexOf("\n\n");
      sepLen = 2;
    }
    String payload = sep < 0 ? part : part.substring(sep + sepLen);
    if (payload.endsWith("\r\n")) {
      payload = payload.substring(0, payload.length() - 2);
    } else if (payload.endsWith("\n")) {
      payload = payload.substring(0, payload.length() - 1);
    }
    return payload.getBytes(ISO_8859_1);
  }

  private static LowLevelHttpResponse jsonResponse(int statusCode, Object payload)
      throws IOException {
    byte[] bytes = JSON_FACTORY.toByteArray(payload);
    return new MockLowLevelHttpResponse()
        .setStatusCode(statusCode)
        .setContentType(Json.MEDIA_TYPE)
        .setContent(bytes)
        .addHeader("Content-Length", String.valueOf(bytes.length));
  }

  private static LowLevelHttpResponse errorResponse(int statusCode, String reason, String message)
      throws IOException {
    GoogleJsonError.ErrorInfo info = new GoogleJsonError.ErrorInfo();
    info.setReason(reason);
    info.setDomain("global");
    info.setMessage(message);
    info.setFactory(JSON_FACTORY);

    GoogleJsonError error = new GoogleJsonError();
    error.setCode(statusCode);
    error.setMessage(message);
    error.setErrors(ImmutableList.of(info));
    error.setFactory(JSON_FACTORY);

    GenericJson envelope = new GenericJson();
    envelope.set("error", error);
    envelope.setFactory(JSON_FACTORY);

    return new MockLowLevelHttpResponse()
        .setStatusCode(statusCode)
        .setContentType(Json.MEDIA_TYPE)
        .setContent(envelope.toString());
  }

  private static Map<String, String> parseQuery(@Nullable String rawQuery) {
    Map<String, String> map = new HashMap<>();
    if (rawQuery == null || rawQuery.isEmpty()) {
      return map;
    }
    for (String pair : rawQuery.split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0) {
        map.put(decode(pair.substring(0, eq)), decode(pair.substring(eq + 1)));
      }
    }
    return map;
  }

  private static String decode(String value) {
    return URLDecoder.decode(value, UTF_8);
  }

  @Nullable
  private static Long parseLongOrNull(@Nullable String value) {
    return value == null || value.isEmpty() ? null : Long.parseLong(value);
  }

  private final class DispatchingRequest extends LowLevelHttpRequest {
    private final String method;
    private final String url;
    private final Map<String, String> headers = new HashMap<>();

    DispatchingRequest(String method, String url) {
      this.method = method;
      this.url = url;
    }

    @Override
    public void addHeader(String name, String value) {
      headers.put(name.toLowerCase(Locale.ROOT), value);
    }

    @Override
    public LowLevelHttpResponse execute() throws IOException {
      if (getContentType() != null && !headers.containsKey("content-type")) {
        headers.put("content-type", getContentType());
      }
      if (getContentEncoding() != null && !headers.containsKey("content-encoding")) {
        headers.put("content-encoding", getContentEncoding());
      }
      byte[] body = new byte[0];
      if (getStreamingContent() != null) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        getStreamingContent().writeTo(out);
        body = out.toByteArray();
      }
      return dispatch(method, url, headers, body);
    }
  }
}
