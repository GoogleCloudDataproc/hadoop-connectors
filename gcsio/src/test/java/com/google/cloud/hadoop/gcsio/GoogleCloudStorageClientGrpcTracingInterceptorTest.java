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

package com.google.cloud.hadoop.gcsio;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.hadoop.util.LoggingUrlRedactor;
import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import com.google.storage.v2.BidiWriteObjectRequest;
import com.google.storage.v2.CancelResumableWriteRequest;
import com.google.storage.v2.ChecksummedData;
import com.google.storage.v2.QueryWriteStatusRequest;
import com.google.storage.v2.StartResumableWriteRequest;
import com.google.storage.v2.StartResumableWriteResponse;
import com.google.storage.v2.StorageGrpc;
import com.google.storage.v2.WriteObjectRequest;
import com.google.storage.v2.WriteObjectResponse;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class GoogleCloudStorageClientGrpcTracingInterceptorTest {
  private static final Logger LOGGER =
      Logger.getLogger(GoogleCloudStorageClientGrpcTracingInterceptor.class.getName());

  private GoogleCloudStorageClientGrpcTracingInterceptor interceptor;
  private AssertingLogHandler logHandler;
  private Level previousLevel;
  private boolean previousUseParentHandlers;

  @Before
  public void setUp() {
    interceptor = new GoogleCloudStorageClientGrpcTracingInterceptor();
    logHandler = new AssertingLogHandler();
    previousLevel = LOGGER.getLevel();
    previousUseParentHandlers = LOGGER.getUseParentHandlers();
    LOGGER.setUseParentHandlers(false);
    LOGGER.addHandler(logHandler);
    LOGGER.setLevel(Level.INFO);
  }

  @After
  public void tearDown() {
    LOGGER.removeHandler(logHandler);
    LOGGER.setLevel(previousLevel);
    LOGGER.setUseParentHandlers(previousUseParentHandlers);
  }

  @Test
  public void formatUploadIdForLog_handlesEmptyAndDigestsNonEmpty() {
    assertThat(GoogleCloudStorageClientGrpcTracingInterceptor.formatUploadIdForLog(null)).isEmpty();
    assertThat(GoogleCloudStorageClientGrpcTracingInterceptor.formatUploadIdForLog("")).isEmpty();
    String secretId = "SECRET_GRPC_UPLOAD_ID";
    assertThat(GoogleCloudStorageClientGrpcTracingInterceptor.formatUploadIdForLog(secretId))
        .isEqualTo(LoggingUrlRedactor.digestToken(secretId));
  }

  @Test
  public void fmtProto_redactsUploadIdAcrossResumableWriteProtos() {
    String secretId = "SECRET_PROTO_UPLOAD_ID";
    String expectedDigest = LoggingUrlRedactor.digestToken(secretId);

    WriteObjectRequest writeReq =
        WriteObjectRequest.newBuilder()
            .setUploadId(secretId)
            .setChecksummedData(
                ChecksummedData.newBuilder().setContent(ByteString.copyFromUtf8("SECRET_BODY")))
            .build();
    String formattedWrite = GoogleCloudStorageClientGrpcTracingInterceptor.fmtProto(writeReq);
    assertThat(formattedWrite).contains(expectedDigest);
    assertThat(formattedWrite).contains("<size (11)>");
    assertThat(formattedWrite).doesNotContain(secretId);
    assertThat(formattedWrite).doesNotContain("SECRET_BODY");
    assertThat(writeReq.getUploadId()).isEqualTo(secretId);

    BidiWriteObjectRequest bidiReq =
        BidiWriteObjectRequest.newBuilder()
            .setUploadId(secretId)
            .setChecksummedData(
                ChecksummedData.newBuilder().setContent(ByteString.copyFromUtf8("BIDI_BODY")))
            .build();
    String formattedBidi = GoogleCloudStorageClientGrpcTracingInterceptor.fmtProto(bidiReq);
    assertThat(formattedBidi).contains(expectedDigest);
    assertThat(formattedBidi).contains("<size (9)>");
    assertThat(formattedBidi).doesNotContain(secretId);
    assertThat(formattedBidi).doesNotContain("BIDI_BODY");

    String formattedStartResp =
        GoogleCloudStorageClientGrpcTracingInterceptor.fmtProto(
            StartResumableWriteResponse.newBuilder().setUploadId(secretId).build());
    assertThat(formattedStartResp).contains(expectedDigest);
    assertThat(formattedStartResp).doesNotContain(secretId);

    String formattedQuery =
        GoogleCloudStorageClientGrpcTracingInterceptor.fmtProto(
            QueryWriteStatusRequest.newBuilder().setUploadId(secretId).build());
    assertThat(formattedQuery).contains(expectedDigest);
    assertThat(formattedQuery).doesNotContain(secretId);

    String formattedCancel =
        GoogleCloudStorageClientGrpcTracingInterceptor.fmtProto(
            CancelResumableWriteRequest.newBuilder().setUploadId(secretId).build());
    assertThat(formattedCancel).contains(expectedDigest);
    assertThat(formattedCancel).doesNotContain(secretId);
  }

  @Test
  public void startResumableWriteAndWriteObject_digestsUploadIdInTraceLogs() {
    String secretUploadId = "SECRET_STREAM_UPLOAD_ID";
    String expectedDigest = LoggingUrlRedactor.digestToken(secretUploadId);

    CapturingCall<StartResumableWriteRequest, StartResumableWriteResponse> startUnderlying =
        new CapturingCall<>();
    ClientCall<StartResumableWriteRequest, StartResumableWriteResponse> startCall =
        interceptor.interceptCall(
            StorageGrpc.getStartResumableWriteMethod(),
            CallOptions.DEFAULT,
            stubChannel(startUnderlying));
    startCall.start(new NoopListener<>(), new Metadata());
    startCall.sendMessage(StartResumableWriteRequest.getDefaultInstance());
    startUnderlying.listener.onMessage(
        StartResumableWriteResponse.newBuilder().setUploadId(secretUploadId).build());
    startUnderlying.listener.onClose(Status.OK, new Metadata());

    CapturingCall<WriteObjectRequest, WriteObjectResponse> writeUnderlying = new CapturingCall<>();
    ClientCall<WriteObjectRequest, WriteObjectResponse> writeCall =
        interceptor.interceptCall(
            StorageGrpc.getWriteObjectMethod(), CallOptions.DEFAULT, stubChannel(writeUnderlying));
    writeCall.start(new NoopListener<>(), new Metadata());
    writeCall.sendMessage(
        WriteObjectRequest.newBuilder().setUploadId(secretUploadId).setWriteOffset(0).build());
    writeUnderlying.listener.onClose(Status.OK, new Metadata());

    String allLogsJson = new Gson().toJson(logHandler.getAllLogRecords());
    assertThat(allLogsJson).doesNotContain(secretUploadId);
    assertThat(allLogsJson).contains(expectedDigest);
    boolean sawDigestedResponse =
        logHandler.getAllLogRecords().stream()
            .map(
                m ->
                    String.valueOf(
                        m.get(GoogleCloudStorageTracingFields.RESPONSE_MESSAGE_AS_STRING.name)))
            .anyMatch(v -> v.contains(expectedDigest));
    boolean sawDigestedRequest =
        logHandler.getAllLogRecords().stream()
            .map(
                m ->
                    String.valueOf(
                        m.get(GoogleCloudStorageTracingFields.REQUEST_MESSAGE_AS_STRING.name)))
            .anyMatch(v -> v.contains(expectedDigest));
    assertThat(sawDigestedResponse).isTrue();
    assertThat(sawDigestedRequest).isTrue();
  }

  @SuppressWarnings("unchecked")
  private static <ReqT, RespT> Channel stubChannel(CapturingCall<ReqT, RespT> call) {
    return new Channel() {
      @Override
      public <RequestT, ResponseT> ClientCall<RequestT, ResponseT> newCall(
          MethodDescriptor<RequestT, ResponseT> methodDescriptor, CallOptions callOptions) {
        return (ClientCall<RequestT, ResponseT>) call;
      }

      @Override
      public String authority() {
        return "storage.googleapis.com";
      }
    };
  }

  private static final class CapturingCall<ReqT, RespT> extends ClientCall<ReqT, RespT> {
    Listener<RespT> listener;

    @Override
    public void start(Listener<RespT> responseListener, Metadata headers) {
      this.listener = responseListener;
    }

    @Override
    public void request(int numMessages) {}

    @Override
    public void cancel(String message, Throwable cause) {}

    @Override
    public void halfClose() {}

    @Override
    public void sendMessage(ReqT message) {}
  }

  private static final class NoopListener<T> extends ClientCall.Listener<T> {}
}
