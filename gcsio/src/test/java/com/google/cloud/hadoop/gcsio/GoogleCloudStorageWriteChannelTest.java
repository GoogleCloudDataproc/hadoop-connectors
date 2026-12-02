/*
 * Copyright 2019 Google LLC. All Rights Reserved.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.hadoop.gcsio;

import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageTestUtils.BUCKET_NAME;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageTestUtils.HTTP_TRANSPORT;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageTestUtils.JSON_FACTORY;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageTestUtils.OBJECT_NAME;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.junit.Assert.assertThrows;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.http.HttpMethods;
import com.google.api.client.http.InputStreamContent;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.services.storage.Storage;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.cloud.hadoop.util.BaseAbstractGoogleAsyncWriteChannel;
import com.google.cloud.hadoop.util.ClientRequestHelper;
import com.google.cloud.hadoop.util.LoggingUrlRedactor;
import com.google.cloud.hadoop.util.RetryHttpInitializer;
import com.google.cloud.hadoop.util.RetryHttpInitializerOptions;
import com.google.common.base.Throwables;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link GoogleCloudStorageWriteChannel} class. */
@RunWith(JUnit4.class)
public class GoogleCloudStorageWriteChannelTest {

  @Test
  public void createRequest_shouldSetKmsKeyName() throws IOException {
    String kmsKeyName = "testKmsKey";

    GoogleCloudStorageWriteChannel writeChannel =
        new GoogleCloudStorageWriteChannel(
            new Storage(HTTP_TRANSPORT, JSON_FACTORY, r -> {}),
            new ClientRequestHelper<>(),
            newDirectExecutorService(),
            AsyncWriteChannelOptions.DEFAULT,
            new StorageResourceId(BUCKET_NAME, OBJECT_NAME),
            CreateObjectOptions.DEFAULT_NO_OVERWRITE.toBuilder().setKmsKeyName(kmsKeyName).build(),
            ObjectWriteConditions.NONE);

    Storage.Objects.Insert request =
        writeChannel.createRequest(
            new InputStreamContent("plain/text", new ByteArrayInputStream(new byte[0])));

    assertThat(request.getKmsKeyName()).isEqualTo(kmsKeyName);
  }

  @Test
  public void write_reuploadFromCache_redactsUploadIdInWarningLog() throws IOException {
    String secretUploadId = "SECRET_REUPLOAD_CACHE_UPLOAD_ID";
    byte[] testData = {1, 2, 3, 4};

    Logger channelLogger = Logger.getLogger(BaseAbstractGoogleAsyncWriteChannel.class.getName());
    List<LogRecord> records = Collections.synchronizedList(new ArrayList<>());
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord logRecord) {
            records.add(logRecord);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Level previousLevel = channelLogger.getLevel();
    boolean previousUseParentHandlers = channelLogger.getUseParentHandlers();
    channelLogger.setUseParentHandlers(false);
    channelLogger.addHandler(handler);
    channelLogger.setLevel(Level.WARNING);
    try {
      GoogleCloudStorageWriteChannel channel =
          createResumableWriteChannel(
              createResumableUploadTransport(secretUploadId, /* failedPuts= */ 1),
              /* uploadCacheSize= */ 1024);

      channel.initialize();
      channel.write(ByteBuffer.wrap(testData));
      channel.close();

      LogRecord warning =
          records.stream()
              .filter(r -> r.getMessage().contains("Reuploading using cached data"))
              .findFirst()
              .orElseThrow(() -> new AssertionError("No reupload warning logged"));
      String loggedError = Throwables.getStackTraceAsString(warning.getThrown());
      assertThat(loggedError).contains("uploadType=resumable");
      assertThat(loggedError)
          .contains("upload_id=" + LoggingUrlRedactor.digestToken(secretUploadId));
      assertThat(warning.getThrown().getStackTrace()).isNotEmpty();
      for (LogRecord logRecord : records) {
        assertThat(logRecord.getMessage()).doesNotContain(secretUploadId);
        if (logRecord.getThrown() != null) {
          assertThat(Throwables.getStackTraceAsString(logRecord.getThrown()))
              .doesNotContain(secretUploadId);
        }
      }
    } finally {
      channelLogger.removeHandler(handler);
      channelLogger.setLevel(previousLevel);
      channelLogger.setUseParentHandlers(previousUseParentHandlers);
    }
  }

  @Test
  public void close_uploadFailureWithoutCache_throwsRedactedHttpError() throws IOException {
    String secretUploadId = "SECRET_NO_CACHE_UPLOAD_ID";
    GoogleCloudStorageWriteChannel channel =
        createResumableWriteChannel(
            createResumableUploadTransport(secretUploadId, /* failedPuts= */ Integer.MAX_VALUE),
            /* uploadCacheSize= */ 0);
    channel.initialize();
    channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3, 4}));

    IOException thrown = assertThrows(IOException.class, channel::close);

    assertThat(thrown).hasCauseThat().isInstanceOf(GoogleJsonResponseException.class);
    assertThat(((GoogleJsonResponseException) thrown.getCause()).getStatusCode()).isEqualTo(503);
    String printed = Throwables.getStackTraceAsString(thrown);
    assertThat(printed).contains("upload_id=" + LoggingUrlRedactor.digestToken(secretUploadId));
    assertThat(printed).doesNotContain(secretUploadId);
  }

  private MockHttpTransport createResumableUploadTransport(String uploadId, int failedPuts) {
    return new MockHttpTransport() {
      int putAttempt = 0;

      @Override
      public LowLevelHttpRequest buildRequest(String method, String url) {
        return new MockLowLevelHttpRequest() {
          @Override
          public LowLevelHttpResponse execute() {
            if (HttpMethods.POST.equals(method)) {
              return new MockLowLevelHttpResponse()
                  .setStatusCode(200)
                  .addHeader(
                      "Location",
                      "https://storage.googleapis.com/upload/storage/v1/b/bucket/o"
                          + "?uploadType=resumable&upload_id="
                          + uploadId);
            }
            if (HttpMethods.PUT.equals(method) && putAttempt++ < failedPuts) {
              return new MockLowLevelHttpResponse().setStatusCode(503);
            }
            return new MockLowLevelHttpResponse()
                .setStatusCode(200)
                .setContentType("application/json")
                .setContent("{\"bucket\":\"bucket\",\"name\":\"object\"}");
          }
        };
      }
    };
  }

  private GoogleCloudStorageWriteChannel createResumableWriteChannel(
      MockHttpTransport transport, int uploadCacheSize) {
    Storage storage =
        new Storage(
            transport,
            GsonFactory.getDefaultInstance(),
            new RetryHttpInitializer(
                /* credential= */ null,
                RetryHttpInitializerOptions.builder().setMaxRequestRetries(0).build()));
    return new GoogleCloudStorageWriteChannel(
        storage,
        new ClientRequestHelper<>(),
        Executors.newCachedThreadPool(),
        AsyncWriteChannelOptions.builder().setUploadCacheSize(uploadCacheSize).build(),
        new StorageResourceId("bucket", "object"),
        CreateObjectOptions.DEFAULT_OVERWRITE,
        ObjectWriteConditions.NONE);
  }
}
