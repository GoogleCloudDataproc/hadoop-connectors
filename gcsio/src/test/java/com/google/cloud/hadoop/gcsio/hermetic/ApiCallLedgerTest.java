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
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.mockTransport;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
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
