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

import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.dataResponse;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.emptyResponse;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.jsonDataResponse;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.jsonErrorResponse;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.mockBatchTransport;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.mockTransport;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.api.client.googleapis.batch.BatchRequest;
import com.google.api.client.googleapis.batch.json.JsonBatchCallback;
import com.google.api.client.googleapis.json.GoogleJsonError;
import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.InputStreamContent;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.http.MultipartContent;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.services.storage.Storage;
import com.google.api.services.storage.model.Bucket;
import com.google.api.services.storage.model.BucketStorageLayout;
import com.google.api.services.storage.model.ComposeRequest;
import com.google.api.services.storage.model.Objects;
import com.google.api.services.storage.model.RewriteResponse;
import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.hadoop.gcsio.hermetic.ApiCallLedger.RpcType;
import com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.ErrorResponses;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ApiCallLedger} and {@link ApiCallFingerprint}. */
@RunWith(JUnit4.class)
public final class ApiCallLedgerTest {

  private static final String BUCKET = "ledger-bucket";
  private static final String OBJECT = "dir/file.bin";

  @Test
  public void classifiesStorageClientRpcsAndTracksBytes() throws IOException {
    byte[] mediaBytes = "payload-bytes".getBytes(UTF_8);
    MockHttpTransport transport =
        mockTransport(
            jsonDataResponse(new Bucket().setName(BUCKET)),
            jsonDataResponse(new BucketStorageLayout().setBucket(BUCKET)),
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName(OBJECT)),
            dataResponse(mediaBytes),
            jsonDataResponse(new Objects()),
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName(OBJECT)),
            jsonDataResponse(new RewriteResponse().setDone(true)),
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName("dst")),
            emptyResponse(204));

    ApiCallLedger ledger = new ApiCallLedger();
    Storage storage =
        new Storage.Builder(transport, GsonFactory.getDefaultInstance(), ledger)
            .setApplicationName("api-call-ledger-test")
            .build();

    storage.buckets().get(BUCKET).execute();
    storage.buckets().getStorageLayout(BUCKET).execute();
    storage.objects().get(BUCKET, OBJECT).execute();
    storage.objects().get(BUCKET, OBJECT).executeMediaAndDownloadTo(new ByteArrayOutputStream());
    storage.objects().list(BUCKET).execute();
    storage.objects().copy(BUCKET, OBJECT, BUCKET, "copy", null).execute();
    storage.objects().rewrite(BUCKET, OBJECT, BUCKET, "rewritten", null).execute();
    storage.objects().compose(BUCKET, "dst", new ComposeRequest()).execute();
    storage.objects().delete(BUCKET, OBJECT).execute();

    ApiCallFingerprint fp = ledger.snapshot();
    fp.assertMatches(
        ImmutableMap.<RpcType, Integer>builder()
            .put(RpcType.BUCKETS_GET, 1)
            .put(RpcType.BUCKETS_GET_STORAGE_LAYOUT, 1)
            .put(RpcType.OBJECTS_GET_METADATA, 1)
            .put(RpcType.OBJECTS_GET_MEDIA, 1)
            .put(RpcType.OBJECTS_LIST, 1)
            .put(RpcType.OBJECTS_COPY, 1)
            .put(RpcType.OBJECTS_REWRITE, 1)
            .put(RpcType.OBJECTS_COMPOSE, 1)
            .put(RpcType.OBJECTS_DELETE, 1)
            .build());
    assertThat(fp.getPhysicalHttpCalls()).isEqualTo(9);
    assertThat(fp.getRetryCount()).isEqualTo(0);
    assertThat(fp.getBytesRead()).isAtLeast(mediaBytes.length);
  }

  @Test
  public void tracksRetriesAndBatchSubOpsSeparately() throws IOException {
    MockHttpTransport transport =
        mockTransport(
            jsonErrorResponse(ErrorResponses.SERVER_ERROR),
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName(OBJECT)));

    ApiCallLedger ledger =
        new ApiCallLedger(
            request ->
                request.setUnsuccessfulResponseHandler(
                    (req, resp, supportsRetry) -> resp.getStatusCode() == 500));
    Storage storage =
        new Storage.Builder(transport, GsonFactory.getDefaultInstance(), ledger)
            .setApplicationName("api-call-ledger-test")
            .build();

    storage.objects().get(BUCKET, OBJECT).execute();
    ledger.recordBatchSubOp(
        "DELETE", "https://storage.googleapis.com/storage/v1/b/b/o/k?ifGenerationMatch=1", 204);

    ApiCallFingerprint fp = ledger.snapshot();
    fp.assertMatches(ImmutableMap.of(RpcType.OBJECTS_GET_METADATA, 2, RpcType.OBJECTS_DELETE, 1));
    assertThat(fp.getPhysicalHttpCalls()).isEqualTo(2);
    assertThat(fp.getRetryCount()).isEqualTo(1);
    assertThat(ledger.getRecords().get(0).getStatusCode()).isEqualTo(500);
    assertThat(ledger.getRecords().get(0).isRetry()).isFalse();
    assertThat(ledger.getRecords().get(1).getStatusCode()).isEqualTo(200);
    assertThat(ledger.getRecords().get(1).isRetry()).isTrue();
  }

  @Test
  public void realBatchRequest_doesNotCountSubRequestsAsPhysicalHttpCalls() throws IOException {
    MockHttpTransport transport =
        mockBatchTransport(
            2,
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName("a")),
            jsonDataResponse(new StorageObject().setBucket(BUCKET).setName("b")));

    ApiCallLedger ledger = new ApiCallLedger();
    Storage storage =
        new Storage.Builder(transport, GsonFactory.getDefaultInstance(), ledger)
            .setApplicationName("api-call-ledger-test")
            .build();

    BatchRequest batch = storage.batch(ledger);
    JsonBatchCallback<StorageObject> noop =
        new JsonBatchCallback<>() {
          @Override
          public void onFailure(GoogleJsonError e, HttpHeaders responseHeaders) {}

          @Override
          public void onSuccess(StorageObject obj, HttpHeaders responseHeaders) {}
        };
    storage.objects().get(BUCKET, "a").queue(batch, noop);
    storage.objects().get(BUCKET, "b").queue(batch, noop);
    batch.execute();
    ledger.recordBatchSubOp("GET", "https://storage.googleapis.com/storage/v1/b/b/o/a", 200);
    ledger.recordBatchSubOp("GET", "https://storage.googleapis.com/storage/v1/b/b/o/b", 200);

    ApiCallFingerprint fp = ledger.snapshot();
    fp.assertMatches(ImmutableMap.of(RpcType.BATCH_HTTP, 1, RpcType.OBJECTS_GET_METADATA, 2));
    assertThat(fp.getPhysicalHttpCalls()).isEqualTo(1);
    assertThat(ledger.getRecords().get(0).isBatchSubOp()).isFalse();
    assertThat(ledger.getRecords().get(1).isBatchSubOp()).isTrue();
    assertThat(ledger.getRecords().get(2).isBatchSubOp()).isTrue();
  }

  @Test
  public void streamingMultipartUpload_tracksStreamedBytesWritten() throws IOException {
    byte[] payload = "streaming-multipart-body-bytes".getBytes(UTF_8);
    MockHttpTransport transport =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest() {
              @Override
              public LowLevelHttpResponse execute() throws IOException {
                if (getStreamingContent() != null) {
                  getStreamingContent().writeTo(new ByteArrayOutputStream());
                }
                return jsonDataResponse(new StorageObject().setBucket(BUCKET).setName(OBJECT));
              }
            };
          }
        };

    MultipartContent multipart = new MultipartContent();
    multipart.addPart(
        new MultipartContent.Part(
            new ByteArrayContent(
                "application/json", "{\"name\":\"dir/file.bin\"}".getBytes(UTF_8))));
    multipart.addPart(
        new MultipartContent.Part(
            new InputStreamContent("application/octet-stream", new ByteArrayInputStream(payload))));

    ApiCallLedger ledger = new ApiCallLedger();
    HttpRequest req =
        transport
            .createRequestFactory(ledger)
            .buildPostRequest(
                new GenericUrl(
                    "https://storage.googleapis.com/upload/storage/v1/b/"
                        + BUCKET
                        + "/o?uploadType=multipart"),
                multipart);
    req.execute();

    ApiCallFingerprint fp = ledger.snapshot();
    fp.assertMatches(ImmutableMap.of(RpcType.OBJECTS_INSERT_MULTIPART, 1));
    assertThat(fp.getBytesWritten()).isGreaterThan(payload.length);
  }

  @Test
  public void unknownRouteFailsClosedAndMismatchFormatsDiffTable() throws IOException {
    MockHttpTransport transport = mockTransport(emptyResponse(200));
    ApiCallLedger ledger = new ApiCallLedger();
    HttpRequest req =
        transport
            .createRequestFactory(ledger)
            .buildPostRequest(
                new GenericUrl("https://storage.googleapis.com/storage/v1/unexpected/route"),
                new ByteArrayContent("application/json", "{}".getBytes(UTF_8)));
    req.execute();

    AssertionError unknownErr =
        assertThrows(
            AssertionError.class, () -> ledger.snapshot().assertMatches(ImmutableMap.of()));
    assertThat(unknownErr).hasMessageThat().contains("UNKNOWN_RPC");

    ledger.reset();
    ledger.recordGrpcCall(RpcType.GRPC_RENAME_FOLDER, "RenameFolder", 0);
    AssertionError diffErr =
        assertThrows(
            AssertionError.class,
            () -> ledger.snapshot().assertMatches(ImmutableMap.of(RpcType.GRPC_RENAME_FOLDER, 2)));
    assertThat(diffErr).hasMessageThat().contains("GRPC_RENAME_FOLDER");
    assertThat(diffErr).hasMessageThat().contains("-1");
  }
}
