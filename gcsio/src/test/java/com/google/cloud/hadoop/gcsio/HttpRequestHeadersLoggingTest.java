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

import static com.google.cloud.hadoop.gcsio.MockGoogleCloudStorageImplFactory.mockedGcsImpl;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.jsonDataResponse;
import static com.google.cloud.hadoop.util.testing.MockHttpTransportHelper.mockTransport;
import static com.google.common.truth.Truth.assertThat;

import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.services.storage.model.Buckets;
import com.google.cloud.hadoop.util.testing.FakeCredentials;
import com.google.cloud.hadoop.util.testing.logging.AssertingHandler;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests that the values of the configured HTTP request headers are kept out of the logs. */
@RunWith(JUnit4.class)
public class HttpRequestHeadersLoggingTest {

  private static final String HEADER_NAME = "x-fake-token";
  private static final String HEADER_VALUE = "fake-header-value";

  private static final GoogleCloudStorageOptions OPTIONS =
      GoogleCloudStorageOptions.builder()
          .setAppName("gcsio-unit-test")
          .setProjectId("fake-project")
          .setHttpRequestHeaders(ImmutableMap.of(HEADER_NAME, HEADER_VALUE))
          .setTraceLogEnabled(true)
          .build();

  private final Logger connectorLogger = Logger.getLogger("com.google.cloud.hadoop");
  private final AssertingHandler logHandler = new AssertingHandler();
  private Level previousLevel;

  @Before
  public void setUp() {
    previousLevel = connectorLogger.getLevel();
    logHandler.setLevel(Level.ALL);
    connectorLogger.addHandler(logHandler);
    connectorLogger.setLevel(Level.ALL);
  }

  @After
  public void tearDown() {
    connectorLogger.removeHandler(logHandler);
    connectorLogger.setLevel(previousLevel);
  }

  @Test
  public void gcsImpl_logsOptionsWithoutHeaderValues() throws IOException {
    mockedGcsImpl(OPTIONS, mockTransport());

    assertThat(capturedLogs()).contains("GCS(options: ");
    assertThat(capturedLogs()).contains(HEADER_NAME);
    assertThat(capturedLogs()).doesNotContain(HEADER_VALUE);
  }

  @Test
  public void gcsFileSystemImpl_logsOptionsWithoutHeaderValues() throws IOException {
    new GoogleCloudStorageFileSystemImpl(
        new FakeCredentials(),
        GoogleCloudStorageFileSystemOptions.builder().setCloudStorageOptions(OPTIONS).build());

    assertThat(capturedLogs()).contains("GoogleCloudStorageFileSystem(options: ");
    assertThat(capturedLogs()).contains(HEADER_NAME);
    assertThat(capturedLogs()).doesNotContain(HEADER_VALUE);
  }

  @Test
  public void request_isTracedWithoutHeaderValues() throws IOException {
    MockHttpTransport transport =
        new MockHttpTransport.Builder()
            .setLowLevelHttpResponse(jsonDataResponse(new Buckets()))
            .build();
    GoogleCloudStorage gcs = mockedGcsImpl(OPTIONS, transport);

    gcs.listBucketNames();

    assertThat(transport.getLowLevelHttpRequest().getFirstHeaderValue(HEADER_NAME))
        .isEqualTo(HEADER_VALUE);
    assertThat(capturedLogs()).contains("request_headers");
    assertThat(capturedLogs()).doesNotContain(HEADER_VALUE);
  }

  private String capturedLogs() {
    return String.join("\n", logHandler.getFormattedLogRecords());
  }
}
