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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.*;

import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.cloud.hadoop.util.AccessBoundary;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.testing.EqualsTester;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class StorageClientProviderTest {

  private static final Credentials TEST_CREDENTIALS = null;
  private static final FeatureHeaderGenerator TEST_FEATURE_HEADER_GENERATOR =
      new FeatureHeaderGenerator(GoogleCloudStorageFileSystemOptions.DEFAULT);

  private static final GoogleCloudStorageOptions TEST_STORAGE_OPTIONS =
      GoogleCloudStorageOptions.builder()
          .setHttpRequestHeaders((ImmutableMap.of("header-key", "header-value")))
          .setTraceLogEnabled(true)
          .setDirectPathPreferred(true)
          .setWriteChannelOptions(AsyncWriteChannelOptions.DEFAULT)
          .setStorageClientCachingEnabled(true)
          .build();

  private static final Function<List<AccessBoundary>, String> TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC =
      (accessBoundaries) -> "token";

  private static final String TEST_PROJECT_PREFIX = "test-project";

  private static final String PROJECT_ENV_VARIABLE = "GOOGLE_CLOUD_PROJECT";

  private StorageClientProvider storageClientProvider;

  private static String testProject = null;

  /** Returns number of times a storage object in cache is referenced among different clients. */
  private int getReferences(StorageClientWrapper storage) {
    return storageClientProvider.storageClientToReferenceMap.getOrDefault(storage, 0);
  }

  private StorageClientWrapper getStorage(
      Credentials credentials, Function<List<AccessBoundary>, String> downscopedAccessTokenFn)
      throws IOException {
    return storageClientProvider.getStorage(
        credentials,
        TEST_STORAGE_OPTIONS,
        null,
        null,
        downscopedAccessTokenFn,
        TEST_FEATURE_HEADER_GENERATOR);
  }

  /** Returns a new credentials object on every call. */
  private static Credentials newCredentials(String token) {
    return GoogleCredentials.create(new AccessToken(token, null));
  }

  /** Returns credentials whose hash code changes on every refresh. */
  private static OAuth2Credentials newRefreshableCredentials() {
    AtomicInteger refreshCount = new AtomicInteger();
    return new OAuth2Credentials(new AccessToken("token-0", null)) {
      @Override
      public AccessToken refreshAccessToken() {
        return new AccessToken("token-" + refreshCount.incrementAndGet(), null);
      }
    };
  }

  /** Returns a new function object on every call. */
  private static Function<List<AccessBoundary>, String> newDownscopedAccessTokenFunc(String token) {
    return (accessBoundaries) -> token;
  }

  @BeforeClass
  public static void beforeClass() {
    if (System.getProperty(PROJECT_ENV_VARIABLE) == null) {
      // Project id is required for storage instantiation.
      testProject = TEST_PROJECT_PREFIX + UUID.randomUUID();
      System.setProperty(PROJECT_ENV_VARIABLE, testProject);
    }
  }

  @AfterClass
  public static void afterCLass() {
    if (Objects.equals(System.getProperty(PROJECT_ENV_VARIABLE), testProject)) {
      System.clearProperty(PROJECT_ENV_VARIABLE);
    }
  }

  @Before
  public void setUp() {
    storageClientProvider = new StorageClientProvider();
  }

  @After
  public void tearDown() throws Exception {
    // Close the storage objects that are still cached so that they do not outlive the test.
    for (StorageClientWrapper storage :
        ImmutableList.copyOf(storageClientProvider.cache.asMap().values())) {
      storage.getStorage().close();
    }
  }

  @Test
  public void getStorage_returnsAndCachesNewStorageObject() throws IOException {
    StorageClientWrapper storage =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertNotNull(storage);
    assertEquals(storageClientProvider.cache.size(), 1);

    StorageClientWrapper cachedStorage =
        storageClientProvider.cache.getIfPresent(
            storageClientProvider.computeCacheKey(
                TEST_CREDENTIALS, TEST_STORAGE_OPTIONS, TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC));
    assertNotNull(cachedStorage);
    assertEquals(storage, cachedStorage);
  }

  @Test
  public void getStorage_cacheDisabled_doesNotCache() throws IOException {
    GoogleCloudStorageOptions disableCacheOptions =
        TEST_STORAGE_OPTIONS.toBuilder().setStorageClientCachingEnabled(false).build();
    StorageClientWrapper storage =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            disableCacheOptions,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertNotNull(storage);
    assertEquals(storageClientProvider.cache.size(), 0);
  }

  @Test
  public void getStorage_returnsCachedStorageObject() throws IOException {
    StorageClientWrapper storage1 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);
    StorageClientWrapper storage2 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertEquals(storageClientProvider.cache.size(), 1);
    // A single storage object should be shared across both the references.
    assertEquals(getReferences(storage1), 2);
    assertEquals(storage1, storage2);
  }

  @Test
  public void getStorage_cacheMiss_returnsNewObject() throws Exception {
    GoogleCloudStorageOptions testOptions =
        TEST_STORAGE_OPTIONS.toBuilder()
            .setTraceLogEnabled(false)
            .setDirectPathPreferred(false)
            .build();

    StorageClientWrapper storage1 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);
    StorageClientWrapper storage2 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            testOptions,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertNotEquals(storage1, storage2);
    assertEquals(getReferences(storage1), 1);
    assertEquals(getReferences(storage2), 1);
  }

  @Test
  public void getStorage_differentDownscopedAccessTokenFunctions_returnsNewObject()
      throws Exception {
    StorageClientWrapper storage1 =
        getStorage(TEST_CREDENTIALS, newDownscopedAccessTokenFunc("token-1"));
    StorageClientWrapper storage2 =
        getStorage(TEST_CREDENTIALS, newDownscopedAccessTokenFunc("token-2"));

    assertThat(storage1).isNotSameInstanceAs(storage2);
    assertThat(storageClientProvider.cache.size()).isEqualTo(2);
    assertThat(getReferences(storage1)).isEqualTo(1);
    assertThat(getReferences(storage2)).isEqualTo(1);
  }

  @Test
  public void getStorage_sameCredentialsObject_returnsCachedStorageObject() throws Exception {
    Credentials credentials = newCredentials("token");

    StorageClientWrapper storage1 = getStorage(credentials, /* downscopedAccessTokenFn= */ null);
    StorageClientWrapper storage2 = getStorage(credentials, /* downscopedAccessTokenFn= */ null);

    assertThat(storage1).isSameInstanceAs(storage2);
    assertThat(storageClientProvider.cache.size()).isEqualTo(1);
    assertThat(getReferences(storage1)).isEqualTo(2);
  }

  @Test
  public void getStorage_differentCredentialsObjects_returnsNewObject() throws Exception {
    Credentials credentials1 = newCredentials("token");
    Credentials credentials2 = newCredentials("token");
    // Credentials are compared by identity, so equal objects still get their own storage object.
    assertThat(credentials1).isEqualTo(credentials2);
    assertThat(credentials1).isNotSameInstanceAs(credentials2);

    StorageClientWrapper storage1 = getStorage(credentials1, /* downscopedAccessTokenFn= */ null);
    StorageClientWrapper storage2 = getStorage(credentials2, /* downscopedAccessTokenFn= */ null);

    assertThat(storage1).isNotSameInstanceAs(storage2);
    assertThat(storageClientProvider.cache.size()).isEqualTo(2);
    assertThat(getReferences(storage1)).isEqualTo(1);
    assertThat(getReferences(storage2)).isEqualTo(1);
  }

  @Test
  public void
      getStorage_sameDownscopedAccessTokenFunction_differentCredentialsObjects_returnsNewObject()
          throws Exception {
    Function<List<AccessBoundary>, String> downscopedAccessTokenFn =
        newDownscopedAccessTokenFunc("token");

    StorageClientWrapper storage1 = getStorage(newCredentials("token"), downscopedAccessTokenFn);
    StorageClientWrapper storage2 = getStorage(newCredentials("token"), downscopedAccessTokenFn);

    assertThat(storage1).isNotSameInstanceAs(storage2);
    assertThat(storageClientProvider.cache.size()).isEqualTo(2);
  }

  @Test
  public void
      getStorage_sameCredentialsObject_differentDownscopedAccessTokenFunctions_returnsNewObject()
          throws Exception {
    Credentials credentials = newCredentials("token");

    StorageClientWrapper storage1 =
        getStorage(credentials, newDownscopedAccessTokenFunc("token-1"));
    StorageClientWrapper storage2 =
        getStorage(credentials, newDownscopedAccessTokenFunc("token-2"));
    StorageClientWrapper storage3 = getStorage(credentials, /* downscopedAccessTokenFn= */ null);

    assertThat(storage1).isNotSameInstanceAs(storage2);
    assertThat(storage1).isNotSameInstanceAs(storage3);
    assertThat(storage2).isNotSameInstanceAs(storage3);
    assertThat(storageClientProvider.cache.size()).isEqualTo(3);
  }

  @Test
  public void close_nonZeroReference_doesNotCloseObject() throws Exception {
    StorageClientWrapper storage1 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);
    StorageClientWrapper storage2 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertEquals(storageClientProvider.cache.size(), 1);
    // A single storage object should be shared across both the references.
    assertEquals(getReferences(storage1), 2);
    assertEquals(storage1, storage2);

    storageClientProvider.close(storage1);
    // Item is not removed from the cache but the reference is reduced.
    assertEquals(storageClientProvider.cache.size(), 1);
    assertEquals(getReferences(storage1), 1);
  }

  @Test
  public void close_zeroReference_closesStorageObject() throws Exception {
    StorageClientWrapper storage1 =
        storageClientProvider.getStorage(
            TEST_CREDENTIALS,
            TEST_STORAGE_OPTIONS,
            null,
            null,
            TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
            TEST_FEATURE_HEADER_GENERATOR);

    assertEquals(storageClientProvider.cache.size(), 1);
    // A single storage object should be shared across both the references.
    assertEquals(getReferences(storage1), 1);

    storageClientProvider.close(storage1);
    // Item is removed from the cache.
    assertEquals(storageClientProvider.cache.size(), 0);
    assertEquals(getReferences(storage1), 0);
    assertFalse(storageClientProvider.storageClientToReferenceMap.containsKey(storage1));
  }

  @Test
  public void close_equalCredentialsObjects_closesOnlyOwnStorageObject() throws Exception {
    Credentials credentials1 = newCredentials("token");
    Credentials credentials2 = newCredentials("token");
    assertThat(credentials1).isEqualTo(credentials2);
    StorageClientWrapper storage1 = getStorage(credentials1, /* downscopedAccessTokenFn= */ null);
    StorageClientWrapper storage2 = getStorage(credentials2, /* downscopedAccessTokenFn= */ null);

    storageClientProvider.close(storage1);

    // Only the storage object of the first credentials is removed from the cache.
    assertThat(storageClientProvider.cache.size()).isEqualTo(1);
    assertThat(storageClientProvider.storageClientToReferenceMap).doesNotContainKey(storage1);
    assertThat(
            storageClientProvider.cache.getIfPresent(
                storageClientProvider.computeCacheKey(
                    credentials1, TEST_STORAGE_OPTIONS, /* downscopedAccessTokenFn= */ null)))
        .isNull();
    assertThat(
            storageClientProvider.cache.getIfPresent(
                storageClientProvider.computeCacheKey(
                    credentials2, TEST_STORAGE_OPTIONS, /* downscopedAccessTokenFn= */ null)))
        .isSameInstanceAs(storage2);
    assertThat(getReferences(storage2)).isEqualTo(1);
  }

  @Test
  public void getStorage_afterCredentialsRefresh_returnsCachedStorageObject() throws Exception {
    OAuth2Credentials credentials = newRefreshableCredentials();
    StorageClientWrapper storage1 = getStorage(credentials, /* downscopedAccessTokenFn= */ null);
    int hashCodeBeforeRefresh = credentials.hashCode();

    credentials.refresh();

    // The refresh changes the hash code of the credentials, but not the cache key.
    assertThat(credentials.hashCode()).isNotEqualTo(hashCodeBeforeRefresh);
    StorageClientWrapper storage2 = getStorage(credentials, /* downscopedAccessTokenFn= */ null);
    assertThat(storage2).isSameInstanceAs(storage1);
    assertThat(storageClientProvider.cache.size()).isEqualTo(1);
    assertThat(getReferences(storage1)).isEqualTo(2);
  }

  @Test
  public void close_afterCredentialsRefresh_removesStorageObjectFromCache() throws Exception {
    OAuth2Credentials credentials = newRefreshableCredentials();
    StorageClientWrapper storage = getStorage(credentials, /* downscopedAccessTokenFn= */ null);
    int hashCodeBeforeRefresh = credentials.hashCode();

    credentials.refresh();
    assertThat(credentials.hashCode()).isNotEqualTo(hashCodeBeforeRefresh);
    storageClientProvider.close(storage);

    assertThat(storageClientProvider.cache.size()).isEqualTo(0);
    assertThat(storageClientProvider.storageClientToReferenceMap).isEmpty();
    assertThat(storageClientProvider.storageToCacheKeyMap).isEmpty();
  }

  @Test
  public void computeCacheKey_equalsAndHashCode() {
    Credentials credentials1 = newCredentials("token");
    Credentials credentials2 = newCredentials("token");
    Function<List<AccessBoundary>, String> tokenFn1 = newDownscopedAccessTokenFunc("token");
    Function<List<AccessBoundary>, String> tokenFn2 = newDownscopedAccessTokenFunc("token");
    GoogleCloudStorageOptions otherOptions =
        TEST_STORAGE_OPTIONS.toBuilder().setTraceLogEnabled(false).build();

    new EqualsTester()
        // The same objects and equal options.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(credentials1, TEST_STORAGE_OPTIONS, tokenFn1),
            storageClientProvider.computeCacheKey(credentials1, TEST_STORAGE_OPTIONS, tokenFn1))
        // Equal credentials that are a different object.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(credentials2, TEST_STORAGE_OPTIONS, tokenFn1))
        // A different function object.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(credentials1, TEST_STORAGE_OPTIONS, tokenFn2))
        // No function.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(
                credentials1, TEST_STORAGE_OPTIONS, /* downscopedAccessTokenFn= */ null))
        // No credentials.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(
                /* credentials= */ null, TEST_STORAGE_OPTIONS, tokenFn1))
        // Neither credentials nor a function.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(
                /* credentials= */ null, TEST_STORAGE_OPTIONS, /* downscopedAccessTokenFn= */ null),
            storageClientProvider.computeCacheKey(
                /* credentials= */ null, TEST_STORAGE_OPTIONS, /* downscopedAccessTokenFn= */ null))
        // Different options.
        .addEqualityGroup(
            storageClientProvider.computeCacheKey(credentials1, otherOptions, tokenFn1))
        .testEquals();
  }

  @Test
  public void getStorageConcurrent_returnsStorage() throws Exception {
    int numThreads = 100;
    ExecutorService executorService = Executors.newFixedThreadPool(100);
    final CountDownLatch latch = new CountDownLatch(numThreads);

    AtomicInteger failures = new AtomicInteger();
    for (int i = 0; i < numThreads; i++) {
      executorService.submit(
          () -> {
            try {
              storageClientProvider.getStorage(
                  TEST_CREDENTIALS,
                  TEST_STORAGE_OPTIONS,
                  null,
                  null,
                  TEST_DOWNSCOPED_ACCESS_TOKEN_FUNC,
                  TEST_FEATURE_HEADER_GENERATOR);
            } catch (IOException e) {
              failures.getAndIncrement();
            } finally {
              latch.countDown();
            }
          });
    }

    boolean isComplete = latch.await(5000, TimeUnit.MILLISECONDS);
    executorService.shutdown();
    if (failures.get() > 0 || !isComplete) {
      fail("Storage creation failed");
    }
    assertEquals(storageClientProvider.cache.size(), 1);
  }
}
