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

import com.google.api.client.http.HttpContent;
import com.google.api.client.http.HttpExecuteInterceptor;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpResponseInterceptor;
import com.google.api.client.http.HttpUnsuccessfulResponseHandler;
import com.google.common.collect.ImmutableList;
import com.google.common.io.CountingOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Deterministic RPC ledger for hermetic GCS tests.
 *
 * <p>Attaches as an {@link HttpRequestInitializer} to classify every HTTP attempt (including
 * retries) into canonical {@link RpcType} buckets, track bytes transferred, and accept batch sub-op
 * and gRPC StorageControl call records. Unknown HTTP routes fail closed as {@link
 * RpcType#UNKNOWN_RPC}.
 */
public final class ApiCallLedger implements HttpRequestInitializer {

  /** Canonical GCS JSON API and StorageControl gRPC operation types. */
  public enum RpcType {
    BUCKETS_GET,
    BUCKETS_INSERT,
    BUCKETS_DELETE,
    BUCKETS_LIST,
    BUCKETS_GET_STORAGE_LAYOUT,
    OBJECTS_GET_METADATA,
    OBJECTS_GET_MEDIA,
    OBJECTS_LIST,
    OBJECTS_INSERT_SIMPLE,
    OBJECTS_INSERT_MULTIPART,
    OBJECTS_RESUMABLE_INIT,
    OBJECTS_RESUMABLE_CHUNK,
    OBJECTS_DELETE,
    OBJECTS_PATCH,
    OBJECTS_UPDATE,
    OBJECTS_COPY,
    OBJECTS_REWRITE,
    OBJECTS_MOVE,
    OBJECTS_COMPOSE,
    BATCH_HTTP,
    GRPC_GET_FOLDER,
    GRPC_LIST_FOLDERS,
    GRPC_CREATE_FOLDER,
    GRPC_DELETE_FOLDER,
    GRPC_RENAME_FOLDER,
    UNKNOWN_RPC
  }

  private static final Pattern BUCKET_PATH = Pattern.compile("^/storage/v1/b/[^/]+$");
  private static final Pattern BUCKET_LAYOUT_PATH =
      Pattern.compile("^/storage/v1/b/[^/]+/storageLayout$");
  private static final Pattern OBJECTS_LIST_PATH = Pattern.compile("^/storage/v1/b/[^/]+/o$");
  private static final Pattern OBJECT_PATH =
      Pattern.compile("^/(?:download/)?storage/v1/b/[^/]+/o/[^/]+$");
  private static final Pattern OBJECT_COPY_PATH =
      Pattern.compile("^/storage/v1/b/[^/]+/o/[^/]+/copyTo/b/[^/]+/o/[^/]+$");
  private static final Pattern OBJECT_REWRITE_PATH =
      Pattern.compile("^/storage/v1/b/[^/]+/o/[^/]+/rewriteTo/b/[^/]+/o/[^/]+$");
  private static final Pattern OBJECT_MOVE_PATH =
      Pattern.compile("^/storage/v1/b/[^/]+/o/[^/]+/moveTo/o/[^/]+$");
  private static final Pattern OBJECT_COMPOSE_PATH =
      Pattern.compile("^/storage/v1/b/[^/]+/o/[^/]+/compose$");
  private static final Pattern UPLOAD_PATH = Pattern.compile("^/upload/storage/v1/b/[^/]+/o$");
  private static final String BATCH_INTERCEPTOR_CLASS =
      "com.google.api.client.googleapis.batch.BatchRequest$BatchInterceptor";
  private static final StackWalker STACK_WALKER = StackWalker.getInstance();

  @Nullable private final HttpRequestInitializer delegate;
  private final List<CallRecord> records = Collections.synchronizedList(new ArrayList<>());

  public ApiCallLedger() {
    this(/* delegate= */ null);
  }

  public ApiCallLedger(@Nullable HttpRequestInitializer delegate) {
    this.delegate = delegate;
  }

  @Override
  public void initialize(HttpRequest request) throws IOException {
    if (delegate != null) {
      delegate.initialize(request);
    }
    HttpExecuteInterceptor existingExec = request.getInterceptor();
    HttpResponseInterceptor existingResp = request.getResponseInterceptor();
    HttpUnsuccessfulResponseHandler existingUnsuccessful = request.getUnsuccessfulResponseHandler();
    AtomicInteger attemptCounter = new AtomicInteger(0);
    AtomicReference<CallRecord> activeRecord = new AtomicReference<>();

    request.setInterceptor(
        req -> {
          if (existingExec != null) {
            existingExec.intercept(req);
          }
          String method = effectiveMethod(req);
          String url = req.getUrl().build();
          RpcType rpcType = classifyHttpRequest(method, url);
          // BatchRequest.BatchInterceptor invokes every queued sub-request's interceptor on the
          // same thread right after the outer POST /batch/storage/v1 call; skip those here so
          // physicalHttpCalls isn't inflated and recordBatchSubOp(...) doesn't double-count them.
          if (rpcType != RpcType.BATCH_HTTP && isBatchSubRequestInvocation()) {
            return;
          }
          boolean isRetry = attemptCounter.getAndIncrement() > 0;
          HttpContent content = req.getContent();
          long knownLength = safeContentLength(content);
          CallRecord record =
              new CallRecord(
                  rpcType,
                  method,
                  URI.create(url).getRawPath(),
                  /* isBatchSubOp= */ false,
                  isRetry,
                  knownLength);
          activeRecord.set(record);
          records.add(record);
          if (content != null
              && hasUnknownLength(content)
              && !(content instanceof CountingHttpContent)) {
            req.setContent(new CountingHttpContent(content, activeRecord));
          }
        });

    request.setUnsuccessfulResponseHandler(
        (req, resp, supportsRetry) -> {
          CallRecord current = activeRecord.get();
          if (current != null) {
            current.complete(resp.getStatusCode(), safeResponseLength(resp));
          }
          return existingUnsuccessful != null
              && existingUnsuccessful.handleResponse(req, resp, supportsRetry);
        });

    request.setResponseInterceptor(
        resp -> {
          CallRecord current = activeRecord.get();
          if (current != null) {
            current.complete(resp.getStatusCode(), safeResponseLength(resp));
          }
          if (existingResp != null) {
            existingResp.interceptResponse(resp);
          }
        });
  }

  /** Records a sub-operation executed inside a {@code POST /batch/storage/v1} payload. */
  public void recordBatchSubOp(String method, String url, int statusCode) {
    RpcType rpcType = classifyHttpRequest(method, url);
    CallRecord record =
        new CallRecord(
            rpcType,
            method,
            URI.create(url).getRawPath(),
            /* isBatchSubOp= */ true,
            /* isRetry= */ false,
            /* bytesWritten= */ 0L);
    record.complete(statusCode, /* bytesRead= */ 0L);
    records.add(record);
  }

  /** Records a gRPC StorageControl operation executed against the in-process fake. */
  public void recordGrpcCall(RpcType rpcType, String method, int statusCode) {
    checkNotNull(rpcType, "rpcType must not be null");
    CallRecord record =
        new CallRecord(
            rpcType,
            "GRPC",
            method,
            /* isBatchSubOp= */ false,
            /* isRetry= */ false,
            /* bytesWritten= */ 0L);
    record.complete(statusCode, /* bytesRead= */ 0L);
    records.add(record);
  }

  public void reset() {
    records.clear();
  }

  public ImmutableList<CallRecord> getRecords() {
    synchronized (records) {
      return ImmutableList.copyOf(records);
    }
  }

  /**
   * Captures an immutable {@link ApiCallFingerprint} of all recorded calls since creation/reset.
   */
  public ApiCallFingerprint snapshot() {
    EnumMap<RpcType, Integer> counts = new EnumMap<>(RpcType.class);
    int physicalHttpCalls = 0;
    int retryCount = 0;
    long bytesRead = 0L;
    long bytesWritten = 0L;
    synchronized (records) {
      for (CallRecord record : records) {
        counts.merge(record.getRpcType(), 1, Integer::sum);
        if (!record.isBatchSubOp() && !"GRPC".equals(record.getMethod())) {
          physicalHttpCalls++;
        }
        if (record.isRetry()) {
          retryCount++;
        }
        bytesRead += record.getBytesRead();
        bytesWritten += record.getBytesWritten();
      }
    }
    return new ApiCallFingerprint(counts, physicalHttpCalls, retryCount, bytesRead, bytesWritten);
  }

  /** Classifies a GCS HTTP JSON API request into a canonical {@link RpcType}. */
  public static RpcType classifyHttpRequest(String method, String url) {
    URI uri = URI.create(url);
    String path = uri.getRawPath();
    String query = uri.getRawQuery() == null ? "" : uri.getRawQuery();

    if ("POST".equals(method) && "/batch/storage/v1".equals(path)) {
      return RpcType.BATCH_HTTP;
    }
    if ("/storage/v1/b".equals(path)) {
      if ("GET".equals(method)) {
        return RpcType.BUCKETS_LIST;
      }
      if ("POST".equals(method)) {
        return RpcType.BUCKETS_INSERT;
      }
    }
    if (BUCKET_LAYOUT_PATH.matcher(path).matches() && "GET".equals(method)) {
      return RpcType.BUCKETS_GET_STORAGE_LAYOUT;
    }
    if (BUCKET_PATH.matcher(path).matches()) {
      if ("GET".equals(method)) {
        return RpcType.BUCKETS_GET;
      }
      if ("DELETE".equals(method)) {
        return RpcType.BUCKETS_DELETE;
      }
    }
    if (OBJECTS_LIST_PATH.matcher(path).matches() && "GET".equals(method)) {
      return RpcType.OBJECTS_LIST;
    }
    if (UPLOAD_PATH.matcher(path).matches()) {
      if ("POST".equals(method)) {
        if (hasQueryParam(query, "uploadType", "resumable")) {
          return RpcType.OBJECTS_RESUMABLE_INIT;
        }
        if (hasQueryParam(query, "uploadType", "multipart")) {
          return RpcType.OBJECTS_INSERT_MULTIPART;
        }
        if (hasQueryParam(query, "uploadType", "media")) {
          return RpcType.OBJECTS_INSERT_SIMPLE;
        }
      }
      if ("PUT".equals(method)) {
        return RpcType.OBJECTS_RESUMABLE_CHUNK;
      }
    }
    if ("POST".equals(method)) {
      if (OBJECT_COPY_PATH.matcher(path).matches()) {
        return RpcType.OBJECTS_COPY;
      }
      if (OBJECT_REWRITE_PATH.matcher(path).matches()) {
        return RpcType.OBJECTS_REWRITE;
      }
      if (OBJECT_MOVE_PATH.matcher(path).matches()) {
        return RpcType.OBJECTS_MOVE;
      }
      if (OBJECT_COMPOSE_PATH.matcher(path).matches()) {
        return RpcType.OBJECTS_COMPOSE;
      }
    }
    if (OBJECT_PATH.matcher(path).matches()) {
      if ("GET".equals(method)) {
        return hasQueryParam(query, "alt", "media")
            ? RpcType.OBJECTS_GET_MEDIA
            : RpcType.OBJECTS_GET_METADATA;
      }
      if ("DELETE".equals(method)) {
        return RpcType.OBJECTS_DELETE;
      }
      if ("PATCH".equals(method)) {
        return RpcType.OBJECTS_PATCH;
      }
      if ("PUT".equals(method)) {
        return RpcType.OBJECTS_UPDATE;
      }
    }
    return RpcType.UNKNOWN_RPC;
  }

  private static String effectiveMethod(HttpRequest request) {
    String override = request.getHeaders().getFirstHeaderStringValue("X-HTTP-Method-Override");
    if (override != null && !override.isEmpty()) {
      return override;
    }
    return request.getRequestMethod();
  }

  private static boolean hasQueryParam(String rawQuery, String key, String expectedValue) {
    if (rawQuery.isEmpty()) {
      return false;
    }
    String target = key + "=" + expectedValue;
    for (String pair : rawQuery.split("&")) {
      if (pair.equals(target)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isBatchSubRequestInvocation() {
    return STACK_WALKER.walk(
        frames -> frames.anyMatch(f -> BATCH_INTERCEPTOR_CLASS.equals(f.getClassName())));
  }

  private static boolean hasUnknownLength(HttpContent content) {
    try {
      return content.getLength() < 0;
    } catch (IOException e) {
      return true;
    }
  }

  private static long safeContentLength(@Nullable HttpContent content) {
    if (content == null) {
      return 0L;
    }
    try {
      return Math.max(0L, content.getLength());
    } catch (IOException e) {
      return 0L;
    }
  }

  private static long safeResponseLength(HttpResponse response) {
    Long headerLen = response.getHeaders().getContentLength();
    return headerLen == null ? 0L : Math.max(0L, headerLen);
  }

  private static final class CountingHttpContent implements HttpContent {
    private final HttpContent delegate;
    private final AtomicReference<CallRecord> activeRecord;

    CountingHttpContent(HttpContent delegate, AtomicReference<CallRecord> activeRecord) {
      this.delegate = delegate;
      this.activeRecord = activeRecord;
    }

    @Override
    public long getLength() throws IOException {
      return delegate.getLength();
    }

    @Override
    public String getType() {
      return delegate.getType();
    }

    @Override
    public boolean retrySupported() {
      return delegate.retrySupported();
    }

    @Override
    public void writeTo(OutputStream out) throws IOException {
      CountingOutputStream countingOut = new CountingOutputStream(out);
      try {
        delegate.writeTo(countingOut);
      } finally {
        CallRecord current = activeRecord.get();
        if (current != null) {
          current.setBytesWritten(countingOut.getCount());
        }
      }
    }
  }

  /** Record of a single observed HTTP attempt, batch sub-op, or gRPC call. */
  public static final class CallRecord {
    private final RpcType rpcType;
    private final String method;
    private final String path;
    private final boolean isBatchSubOp;
    private final boolean isRetry;
    private volatile long bytesWritten;
    private volatile int statusCode;
    private volatile long bytesRead;

    CallRecord(
        RpcType rpcType,
        String method,
        String path,
        boolean isBatchSubOp,
        boolean isRetry,
        long bytesWritten) {
      this.rpcType = rpcType;
      this.method = method;
      this.path = path;
      this.isBatchSubOp = isBatchSubOp;
      this.isRetry = isRetry;
      this.bytesWritten = bytesWritten;
    }

    void setBytesWritten(long bytesWritten) {
      this.bytesWritten = bytesWritten;
    }

    void complete(int statusCode, long bytesRead) {
      this.statusCode = statusCode;
      this.bytesRead = bytesRead;
    }

    public RpcType getRpcType() {
      return rpcType;
    }

    public String getMethod() {
      return method;
    }

    public String getPath() {
      return path;
    }

    public boolean isBatchSubOp() {
      return isBatchSubOp;
    }

    public boolean isRetry() {
      return isRetry;
    }

    public int getStatusCode() {
      return statusCode;
    }

    public long getBytesRead() {
      return bytesRead;
    }

    public long getBytesWritten() {
      return bytesWritten;
    }
  }
}
