/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.hadoop.gcsio;

import static com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.getStandardOptionBuilder;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.hadoop.util.AccessBoundary;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for GoogleCloudStorageClientImpl caching. */
@RunWith(JUnit4.class)
public class GoogleCloudStorageJavaStorageClientCachingIntegrationTest {

  private static final Function<List<AccessBoundary>, String> TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC =
      ignore -> "testDownscopedAccessToken";

  private final List<GoogleCloudStorageClientImpl> createdClients = new ArrayList<>();

  @After
  public void tearDown() {
    // Close the clients so that cached storage clients do not outlive the test.
    for (GoogleCloudStorageClientImpl client : createdClients) {
      client.close();
    }
  }

  @Test
  public void reusesCachedStorageClient_cacheEnabled() throws IOException {
    GoogleCloudStorageClientImpl test_gcs1 = createGcsClient(null, true);
    GoogleCloudStorageClientImpl test_gcs2 = createGcsClient(null, true);

    assertEquals(test_gcs1.storageWrapper, test_gcs2.storageWrapper);
  }

  @Test
  public void createsNewClient_cacheEnabled() throws IOException {
    GoogleCloudStorageOptions.Builder testOptionsBuilder =
        getStandardOptionBuilder()
            .setTraceLogEnabled(true)
            .setHttpRequestHeaders((ImmutableMap.of("header-key", "header-value")));
    GoogleCloudStorageClientImpl test_gcs1 = createGcsClient(testOptionsBuilder, true);
    GoogleCloudStorageClientImpl test_gcs2 = createGcsClient(null, true);

    assertNotEquals(test_gcs1.storageWrapper, test_gcs2.storageWrapper);
  }

  @Test
  public void createsNewClient_cacheEnabled_differentDownscopedAccessTokenFn() throws IOException {
    GoogleCloudStorageClientImpl gcs1 =
        createGcsClient(null, true, newDownscopedAccessTokenFunc("testDownscopedAccessToken"));
    GoogleCloudStorageClientImpl gcs2 =
        createGcsClient(null, true, newDownscopedAccessTokenFunc("testDownscopedAccessToken"));

    assertThat(gcs1.storageWrapper).isNotSameInstanceAs(gcs2.storageWrapper);
  }

  @Test
  public void reusesCachedStorageClient_cacheEnabled_sameCredentials() throws IOException {
    Credentials credentials = newCredentials();
    GoogleCloudStorageClientImpl gcs1 =
        createGcsClient(null, true, credentials, /* downscopedAccessTokenFn= */ null);
    GoogleCloudStorageClientImpl gcs2 =
        createGcsClient(null, true, credentials, /* downscopedAccessTokenFn= */ null);

    assertThat(gcs1.storageWrapper).isSameInstanceAs(gcs2.storageWrapper);
  }

  @Test
  public void createsNewClient_cacheEnabled_differentCredentials() throws IOException {
    Credentials credentials1 = newCredentials();
    Credentials credentials2 = newCredentials();
    // The credentials are equal, but they are different objects.
    assertThat(credentials1).isEqualTo(credentials2);

    GoogleCloudStorageClientImpl gcs1 =
        createGcsClient(null, true, credentials1, /* downscopedAccessTokenFn= */ null);
    GoogleCloudStorageClientImpl gcs2 =
        createGcsClient(null, true, credentials2, /* downscopedAccessTokenFn= */ null);

    assertThat(gcs1.storageWrapper).isNotSameInstanceAs(gcs2.storageWrapper);
  }

  @Test
  public void createsNewClient_cacheDisabled() throws IOException {
    GoogleCloudStorageClientImpl test_gcs1 = createGcsClient(null, false);
    GoogleCloudStorageClientImpl test_gcs2 = createGcsClient(null, false);

    assertNotEquals(test_gcs1.storageWrapper, test_gcs2.storageWrapper);
  }

  /** Returns a new function object on every call. */
  private static Function<List<AccessBoundary>, String> newDownscopedAccessTokenFunc(String token) {
    return ignore -> token;
  }

  /** Returns a new credentials object on every call. */
  private static Credentials newCredentials() {
    return GoogleCredentials.create(new AccessToken("testAccessToken", null));
  }

  private GoogleCloudStorageClientImpl createGcsClient(
      @Nullable GoogleCloudStorageOptions.Builder optionsBuilder, boolean enableCache)
      throws IOException {
    return createGcsClient(optionsBuilder, enableCache, TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC);
  }

  private GoogleCloudStorageClientImpl createGcsClient(
      @Nullable GoogleCloudStorageOptions.Builder optionsBuilder,
      boolean enableCache,
      Function<List<AccessBoundary>, String> downscopedAccessTokenFn)
      throws IOException {
    return createGcsClient(
        optionsBuilder, enableCache, /* credentials= */ null, downscopedAccessTokenFn);
  }

  private GoogleCloudStorageClientImpl createGcsClient(
      @Nullable GoogleCloudStorageOptions.Builder optionsBuilder,
      boolean enableCache,
      @Nullable Credentials credentials,
      @Nullable Function<List<AccessBoundary>, String> downscopedAccessTokenFn)
      throws IOException {
    if (optionsBuilder == null) {
      optionsBuilder = getStandardOptionBuilder();
    }
    optionsBuilder.setStorageClientCachingEnabled(enableCache);
    GoogleCloudStorageClientImpl client =
        GoogleCloudStorageClientImpl.builder()
            .setOptions(optionsBuilder.build())
            .setCredentials(credentials)
            .setDownscopedAccessTokenFn(downscopedAccessTokenFn)
            .build();
    createdClients.add(client);
    return client;
  }
}
