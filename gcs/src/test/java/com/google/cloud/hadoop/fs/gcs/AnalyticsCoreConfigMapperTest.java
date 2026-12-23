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
package com.google.cloud.hadoop.fs.gcs;

import static com.google.common.truth.Truth.assertThat;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_CREDENTIAL_PROVIDER_PATH;
import static org.junit.Assert.assertThrows;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.gcs.analyticscore.client.GcsCacheOptions;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions.Protocol;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.GcsRetryOptions;
import com.google.cloud.gcs.analyticscore.client.GcsVectoredReadOptions;
import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.gcs.analyticscore.client.auth.GcsAuthOptions;
import com.google.cloud.hadoop.fs.gcs.auth.TestDelegationTokenBindingImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link AnalyticsCoreConfigMapper}. */
@RunWith(JUnit4.class)
public class AnalyticsCoreConfigMapperTest {

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  /**
   * Mappings emitted for every configuration (default HTTP protocol): the user agent, default auth
   * type, HTTP timeouts, transport selection, and connector-applied Analytics Core read defaults.
   */
  private static final Map<String, String> EXPECTED_MANDATORY_MAPPINGS =
      ImmutableMap.<String, String>builder()
          .put("fs.gs." + AnalyticsCoreConfigMapper.USER_AGENT_KEY, GoogleHadoopFileSystem.GHFS_ID)
          .put("fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY, "COMPUTE_ENGINE")
          .put("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, Protocol.HTTP.name())
          .put("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY, "false")
          .put("fs.gs." + AnalyticsCoreConfigMapper.HTTP_CONNECT_TIMEOUT_KEY, "5000")
          .put("fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY, "5000")
          .put(
              "fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY,
              String.valueOf(
                  GoogleHadoopFileSystemConfiguration.defaultVectoredReadThreadCount(
                      Runtime.getRuntime().availableProcessors())))
          .put(
              "fs.gs." + AnalyticsCoreConfigMapper.SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY,
              String.valueOf(
                  AnalyticsCoreConfigMapper.DEFAULT_SMALL_FILE_FOOTER_PREFETCH_SIZE_BYTES))
          .put(
              "fs.gs." + AnalyticsCoreConfigMapper.READ_CHUNK_SIZE_KEY,
              String.valueOf(AnalyticsCoreConfigMapper.DEFAULT_READ_CHUNK_SIZE_BYTES))
          .buildOrThrow();

  private static final String HTTP_MAX_RETRY =
      GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.getKey();
  private static final String RETRY_MAX_ATTEMPTS =
      "fs.gs." + AnalyticsCoreConfigMapper.RETRY_MAX_ATTEMPTS_KEY;
  private static final String RETRY_TOTAL_TIMEOUT_MS =
      "fs.gs." + AnalyticsCoreConfigMapper.RETRY_TOTAL_TIMEOUT_MS_KEY;
  private static final String RETRY_INITIAL_DELAY_MS =
      "fs.gs.analytics-core.retry.initial-delay-ms";
  private static final String RETRY_DELAY_MULTIPLIER =
      "fs.gs.analytics-core.retry.delay-multiplier";
  private static final String RETRY_MAX_DELAY_MS = "fs.gs.analytics-core.retry.max-delay-ms";

  /** Every Analytics Core retry key, with the {@code fs.gs.} prefix. */
  private static final ImmutableList<String> ALL_RETRY_KEYS =
      ImmutableList.of(
          RETRY_MAX_ATTEMPTS,
          RETRY_INITIAL_DELAY_MS,
          RETRY_DELAY_MULTIPLIER,
          RETRY_MAX_DELAY_MS,
          RETRY_TOTAL_TIMEOUT_MS);

  @Test
  public void mapConfigs_mapsConnectorPropertiesToAnalyticsCore() {
    Configuration config = createTestConfiguration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PROJECT_ID_KEY))
        .isEqualTo("my-project");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isEqualTo("user-project");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.SERVICE_HOST_KEY))
        .isEqualTo("http://emulator:8080/");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY))
        .isEqualTo("10");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.MAX_MERGE_GAP_KEY))
        .isEqualTo("1024");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.MAX_MERGE_SIZE_KEY))
        .isEqualTo("2048");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.FILE_ACCESS_PATTERN_KEY))
        .isEqualTo("RANDOM");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY))
        .isEqualTo("50");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY))
        .isEqualTo("100");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.ADAPTIVE_READ_SEQ_THRESHOLD_KEY))
        .isEqualTo("5");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_CHUNK_SIZE_KEY))
        .isEqualTo("33554432");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_TYPE_KEY))
        .isEqualTo("CHUNK_UPLOAD");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_BUFFER_COUNT_KEY))
        .isEqualTo("5");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_BUFFER_CAPACITY_KEY))
        .isEqualTo("16777216");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_PART_FILE_CLEANUP_TYPE_KEY))
        .isEqualTo("ALWAYS");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_PART_FILE_NAME_PREFIX_KEY))
        .isEqualTo("prefix-");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY))
        .isEqualTo("my-csek-key");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.CHECKSUM_VALIDATION_ENABLED_KEY))
        .isEqualTo("true");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.USER_AGENT_KEY))
        .isEqualTo(GoogleHadoopFileSystem.GHFS_ID);
    // createTestConfiguration() selects STORAGE_CLIENT without bidi.
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY))
        .isEqualTo(Protocol.GRPC.name());
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY))
        .isEqualTo("false");
  }

  @Test
  public void mapConfigs_byteSizeValuesWithBinaryPrefix_areConvertedToBytes() {
    // Hadoop 3.5 core-default.xml sets these keys with binary prefixes (e.g. "8m").
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(), "8m");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(), "2M");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_RANGE_MIN_SEEK.getKey(), "4k");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_MERGED_RANGE_MAX_SIZE.getKey(),
        " 8m ");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey(), "64m");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_CAPACITY.getKey(), "1g");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY))
        .isEqualTo(String.valueOf(8L * 1024 * 1024));
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY))
        .isEqualTo(String.valueOf(2L * 1024 * 1024));
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.MAX_MERGE_GAP_KEY))
        .isEqualTo(String.valueOf(4L * 1024));
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.MAX_MERGE_SIZE_KEY))
        .isEqualTo(String.valueOf(8L * 1024 * 1024));
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_CHUNK_SIZE_KEY))
        .isEqualTo(String.valueOf(64L * 1024 * 1024));
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_BUFFER_CAPACITY_KEY))
        .isEqualTo(String.valueOf(1024L * 1024 * 1024));

    // End to end: Analytics Core must parse all six converted values without throwing.
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    GcsClientOptions clientOptions = options.getGcsClientOptions();
    GcsReadOptions readOptions = clientOptions.getGcsReadOptions();
    assertThat(readOptions.getInplaceSeekLimit()).isEqualTo(8 * 1024 * 1024);
    assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(2 * 1024 * 1024);
    assertThat(clientOptions.getUploadChunkSize()).isEqualTo(64 * 1024 * 1024);
    assertThat(clientOptions.getPcuBufferCapacity()).isEqualTo(1024 * 1024 * 1024);
    // The merge-gap / merged-size getters are package-private in Analytics Core; parsing the
    // vectored options from the same map is enough to prove the converted values are accepted.
    assertThat(readOptions.getGcsVectoredReadOptions()).isNotNull();
    assertThat(GcsVectoredReadOptions.createFromOptions(mapped, "fs.gs.")).isNotNull();
  }

  @Test
  public void mapConfigs_byteSizeValuesWithBinaryPrefix_matchConnectorGetLongBytes() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    String key = GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey();
    config.set(key, "8m");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(
            Long.parseLong(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY)))
        .isEqualTo(config.getLongBytes(key, -1));
  }

  @Test
  public void mapConfigs_byteSizeValuesWithoutPrefix_arePassedThroughUnchanged() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(),
        "8388608");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey(), "0");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY))
        .isEqualTo("8388608");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_CHUNK_SIZE_KEY))
        .isEqualTo("0");
  }

  @Test
  public void mapConfigs_malformedByteSizeValues_throwNamingTheKey() {
    String key = GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey();
    // string2long surfaces IllegalArgumentException ("8mb"), NumberFormatException ("xm") and
    // StringIndexOutOfBoundsException ("") respectively; all must be normalised.
    for (String malformed : new String[] {"8mb", "xm", "", "   "}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.set(key, malformed);

      IllegalArgumentException e =
          assertThrows(
              "value: '" + malformed + "'",
              IllegalArgumentException.class,
              () -> AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."));

      assertThat(e).hasMessageThat().contains(key);
      assertThat(e).hasMessageThat().contains("'" + malformed + "'");
    }
  }

  @Test
  public void mapConfigs_nonByteSizeNumericKeys_areNotConverted() {
    // fs.gs.vectored.read.threads is read with getInt by the connector, so a binary prefix is
    // not a valid value for it and the mapper must not silently reinterpret it.
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.set(GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_THREADS.getKey(), "8m");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_COUNT.getKey(), "2k");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY))
        .isEqualTo("8m");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PCU_BUFFER_COUNT_KEY))
        .isEqualTo("2k");
  }

  @Test
  public void mapConfigs_byteSizeValuesAboveIntRange_areConvertedButRejectedByAnalyticsCore() {
    // The connector reads this key as a long, so 4g is a valid value and the mapper converts it.
    // Analytics Core 1.6.0, however, parses all mapped byte-size options as int and rejects values
    // above Integer.MAX_VALUE. The mapper intentionally does not clamp or range-check; that limit
    // belongs to Analytics Core.
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(), "4g");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    String converted = mapped.get("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY);
    assertThat(converted).isEqualTo(String.valueOf(4L * 1024 * 1024 * 1024));
    assertThat(Long.parseLong(converted)).isGreaterThan((long) Integer.MAX_VALUE);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsFileSystemOptions.createFromOptions(mapped, "fs.gs."));
    assertThat(e).hasMessageThat().contains("Integer.MAX_VALUE");
  }

  @Test
  public void byteSizeKeys_areAllMappedConnectorKeys() {
    // Drift guard: BYTE_SIZE_KEYS is only consulted for keys that go through
    // mapAndRemoveSource, so an entry missing from the mapping table would be dead.
    assertThat(AnalyticsCoreConfigMapper.HADOOP_TO_ANALYTICS_CORE_KEY_MAPPINGS.keySet())
        .containsAtLeastElementsIn(AnalyticsCoreConfigMapper.BYTE_SIZE_KEYS);
  }

  @Test
  public void mapConfigs_removesMappedConnectorPropertiesFromResult() {
    Configuration config = createTestConfiguration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_PROJECT_ID.getKey()))
        .isFalse();
    assertThat(mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_ROOT_URL.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_PROJECT_ID.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_THREADS.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_RANGE_MIN_SEEK.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_MERGED_RANGE_MAX_SIZE
                    .getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE
                    .getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_FADVISE_REQUEST_TRACK_COUNT.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_COUNT.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_CAPACITY.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_NAME_PREFIX.getKey()))
        .isFalse();
    assertThat(mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey()))
        .isFalse();
    assertThat(
            mapped.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_WRITE_ROLLING_CHECKSUM_ENABLE.getKey()))
        .isFalse();
    assertThat(mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey()))
        .isFalse();
    assertThat(mapped.containsKey(GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.getKey()))
        .isFalse();
  }

  @Test
  public void mapConfigs_mapsFadviseModesCorrectly() {
    Configuration config = new Configuration();

    config.set(GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(), "SEQUENTIAL");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.FILE_ACCESS_PATTERN_KEY))
        .isEqualTo("SEQUENTIAL");

    config.set(GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(), "RANDOM");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.FILE_ACCESS_PATTERN_KEY))
        .isEqualTo("RANDOM");

    config.set(GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(), "AUTO");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.FILE_ACCESS_PATTERN_KEY))
        .isEqualTo("AUTO_SEQUENTIAL");

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(), "AUTO_RANDOM");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.FILE_ACCESS_PATTERN_KEY))
        .isEqualTo("AUTO_RANDOM");
  }

  @Test
  public void mapConfigs_mapsUserAgentWithSuffix() {
    Configuration config = new Configuration();
    config.set("fs.gs.application.name.suffix", "-my-suffix");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.USER_AGENT_KEY))
        .isEqualTo(GoogleHadoopFileSystem.GHFS_ID + "-my-suffix");
  }

  @Test
  public void mapConfigs_preservesUnmappedPropertiesWithPrefix() {
    Configuration config = new Configuration();
    config.set("fs.gs.some.other.prop", "val");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs.some.other.prop")).isEqualTo("val");
  }

  @Test
  public void mapConfigs_returnsOnlyMandatoryMappingsWhenNoMatchingPrefix() {
    Configuration config = new Configuration(false);
    config.set("other.prefix.prop", "val");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsExactlyEntriesIn(EXPECTED_MANDATORY_MAPPINGS);
  }

  @Test
  public void mapConfigs_returnsOnlyMandatoryMappingsWhenConfigIsEmpty() {
    Configuration config = new Configuration(false);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsExactlyEntriesIn(EXPECTED_MANDATORY_MAPPINGS);
  }

  @Test
  public void mapConfigs_mapsEncryptionKeyToEncryptionAndDecryptionKeys() {
    Configuration config = new Configuration();
    config.set(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey(), "csek-value");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY,
            "csek-value",
            "fs.gs." + AnalyticsCoreConfigMapper.DECRYPTION_KEY_KEY,
            "csek-value");
    assertThat(mapped)
        .doesNotContainKey(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey());
  }

  @Test
  public void mapConfigs_resolvesEncryptionKeyFromCredentialProvider() throws Exception {
    Configuration config = new Configuration();
    config.set(
        HADOOP_SECURITY_CREDENTIAL_PROVIDER_PATH,
        "jceks://file" + tempFolder.getRoot().toPath().resolve("secrets.jceks").toUri().getPath());
    CredentialProvider credentialProvider = CredentialProviderFactory.getProviders(config).get(0);
    credentialProvider.createCredentialEntry(
        GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey(),
        "jceks-csek-value".toCharArray());
    credentialProvider.flush();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY,
            "jceks-csek-value",
            "fs.gs." + AnalyticsCoreConfigMapper.DECRYPTION_KEY_KEY,
            "jceks-csek-value");
  }

  @Test
  public void mapConfigs_encryptionKeySet_overridesAnalyticsCoreSpelledKeys() {
    Configuration config = new Configuration();
    config.set(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey(), "connector-value");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY, "analytics-core-value");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.DECRYPTION_KEY_KEY, "analytics-core-value");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY,
            "connector-value",
            "fs.gs." + AnalyticsCoreConfigMapper.DECRYPTION_KEY_KEY,
            "connector-value");
  }

  @Test
  public void mapConfigs_encryptionKeyUnset_omitsEncryptionAndDecryptionKeys() {
    Configuration config = new Configuration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.ENCRYPTION_KEY_KEY);
    assertThat(mapped).doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.DECRYPTION_KEY_KEY);
  }

  @Test
  public void mapConfigs_mapsUniverseDomainAndProxySettings() {
    Configuration config = createTransportConfiguration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.UNIVERSE_DOMAIN_KEY,
            "my-universe.test",
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY,
            "proxy-host:1234",
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_USERNAME_KEY,
            "proxy-user",
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_PASSWORD_KEY,
            "proxy-password");
  }

  @Test
  public void mapConfigs_proxyAddress_rejectsHttpsAndInvalidSchemesAndMapsHttp() {
    for (String invalid : new String[] {"https://proxy-host:1234", "  https://proxy-host:1234  "}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.set("fs.gs.proxy.address", invalid);

      IllegalArgumentException thrown =
          assertThrows(
              "proxyAddress=" + invalid,
              IllegalArgumentException.class,
              () -> AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."));
      assertThat(thrown).hasMessageThat().contains("HTTPS proxy address");
    }

    String[][] validCases = {
      {"proxy-host:1234", "proxy-host:1234"},
      {"http://proxy-host:1234", "http://proxy-host:1234"},
      {"  http://proxy-host:1234  ", "http://proxy-host:1234"},
      {"HTTP://proxy-host:1234", "http://proxy-host:1234"}
    };
    for (String[] testCase : validCases) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.set("fs.gs.proxy.address", testCase[0]);

      Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
      assertThat(mapped)
          .containsEntry("fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY, testCase[1]);
    }

    Configuration blankConfig = new Configuration(/* loadDefaults= */ false);
    blankConfig.set("fs.gs.proxy.address", "   ");
    assertThat(AnalyticsCoreConfigMapper.mapConfigs(blankConfig, "fs.gs."))
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY);
  }

  @Test
  public void mapConfigs_resolvesProxyPasswordFromCredentialProvider() throws Exception {
    Configuration config = new Configuration();
    config.set(
        HADOOP_SECURITY_CREDENTIAL_PROVIDER_PATH,
        "jceks://file"
            + tempFolder.getRoot().toPath().resolve("proxy-secrets.jceks").toUri().getPath());
    CredentialProvider credentialProvider = CredentialProviderFactory.getProviders(config).get(0);
    credentialProvider.createCredentialEntry(
        "fs.gs.proxy.password", "jceks-proxy-password".toCharArray());
    credentialProvider.flush();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.PROXY_PASSWORD_KEY))
        .isEqualTo("jceks-proxy-password");
  }

  @Test
  public void mapConfigs_mapsHttpTimeoutsInMillis() {
    Configuration config = new Configuration();
    config.set("fs.gs.http.connect-timeout", "30s");
    config.set("fs.gs.http.read-timeout", "0");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.HTTP_CONNECT_TIMEOUT_KEY,
            "30000",
            "fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY,
            "0");
  }

  @Test
  public void mapConfigs_transportSettingsUnset_omitsAnalyticsCoreKeys() {
    Configuration config = new Configuration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs." + AnalyticsCoreConfigMapper.SERVICE_HOST_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.UNIVERSE_DOMAIN_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_USERNAME_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_PASSWORD_KEY);
  }

  @Test
  public void mapConfigs_removesConnectorSpelledAuthAndProxyKeys() {
    Configuration config = createTransportConfiguration();
    config.set("fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE");
    config.set("fs.gs.auth.service.account.json.keyfile", "/path/to/key.json");
    config.set("fs.gs.auth.impersonation.service.account", "sa@proj.iam.gserviceaccount.com");
    config.set("fs.gs.token.server.url", "https://token.example/token");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            GoogleHadoopFileSystemConfiguration.GCS_UNIVERSE_DOMAIN.getKey(),
            "fs.gs.proxy.address",
            "fs.gs.proxy.username",
            "fs.gs.proxy.password",
            "fs.gs.auth.type",
            "fs.gs.auth.service.account.json.keyfile",
            "fs.gs.auth.impersonation.service.account",
            "fs.gs.token.server.url");
  }

  @Test
  public void mapConfigs_mapsServiceAccountKeyfileAuth() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE");
    config.set("fs.gs.auth.service.account.json.keyfile", "/path/to/sa.json");
    config.set("fs.gs.token.server.url", "https://token.example/token");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "SERVICE_ACCOUNT_JSON_KEYFILE",
            "fs.gs." + AnalyticsCoreConfigMapper.SERVICE_ACCOUNT_JSON_KEYFILE_KEY,
            "/path/to/sa.json",
            "fs.gs." + AnalyticsCoreConfigMapper.TOKEN_SERVER_URI_KEY,
            "https://token.example/token");
  }

  @Test
  public void mapConfigs_mapsWorkloadIdentityFederationAuthAndRenamesEnumValue() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE");
    config.set("fs.gs.auth.workload.identity.federation.credential.config.file", "/path/wif.json");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "WORKLOAD_IDENTITY_FEDERATION",
            "fs.gs." + AnalyticsCoreConfigMapper.WORKLOAD_IDENTITY_CREDENTIAL_CONFIG_FILE_KEY,
            "/path/wif.json");
  }

  @Test
  public void mapConfigs_mapsUserCredentialsFromCredentialProvider() throws Exception {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "USER_CREDENTIALS");
    config.set("fs.gs.auth.client.id", "my-client-id");
    config.set("fs.gs.token.server.url", "https://token.example/token");
    config.set(
        HADOOP_SECURITY_CREDENTIAL_PROVIDER_PATH,
        "jceks://file"
            + tempFolder.getRoot().toPath().resolve("user-creds.jceks").toUri().getPath());
    CredentialProvider credentialProvider = CredentialProviderFactory.getProviders(config).get(0);
    credentialProvider.createCredentialEntry(
        "fs.gs.auth.client.secret", "jceks-client-secret".toCharArray());
    credentialProvider.createCredentialEntry(
        "fs.gs.auth.refresh.token", "jceks-refresh-token".toCharArray());
    credentialProvider.flush();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "USER_CREDENTIALS",
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_ID_KEY,
            "my-client-id",
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_SECRET_KEY,
            "jceks-client-secret",
            "fs.gs." + AnalyticsCoreConfigMapper.REFRESH_TOKEN_KEY,
            "jceks-refresh-token",
            "fs.gs." + AnalyticsCoreConfigMapper.TOKEN_SERVER_URI_KEY,
            "https://token.example/token");
  }

  @Test
  public void mapConfigs_mapsTokenServerUrlForApplicationDefault() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    config.set("fs.gs.token.server.url", "https://token.example/token");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.TOKEN_SERVER_URI_KEY))
        .isEqualTo("https://token.example/token");
  }

  @Test
  public void mapConfigs_inactiveAuthTypeKeys_areNotForwarded() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "COMPUTE_ENGINE");
    config.set("fs.gs.auth.service.account.json.keyfile", "/path/to/sa.json");
    config.set("fs.gs.auth.client.id", "my-client-id");
    config.set("fs.gs.auth.client.secret", "my-client-secret");
    config.set("fs.gs.auth.refresh.token", "my-refresh-token");
    config.set("fs.gs.token.server.url", "https://token.example/token");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs." + AnalyticsCoreConfigMapper.SERVICE_ACCOUNT_JSON_KEYFILE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_ID_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_SECRET_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.REFRESH_TOKEN_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.TOKEN_SERVER_URI_KEY);
  }

  @Test
  public void mapConfigs_resolvesPerUserImpersonationIntoTargetPrincipal() throws Exception {
    Configuration config = new Configuration();
    String currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
    config.set(
        "fs.gs.auth.impersonation.service.account.for.user." + currentUser,
        "user-sa@proj.iam.gserviceaccount.com");
    config.set(
        "fs.gs.auth.impersonation.service.account", "static-sa@proj.iam.gserviceaccount.com");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.IMPERSONATION_SERVICE_ACCOUNT_KEY))
        .isEqualTo("user-sa@proj.iam.gserviceaccount.com");
  }

  @Test
  public void mapConfigs_blankImpersonationServiceAccount_throwsIllegalArgumentException()
      throws Exception {
    Configuration staticBlankConfig = new Configuration();
    staticBlankConfig.set("fs.gs.auth.impersonation.service.account", "   ");

    assertThrows(
        IllegalArgumentException.class,
        () -> AnalyticsCoreConfigMapper.mapConfigs(staticBlankConfig, "fs.gs."));

    Configuration userOverrideBlankConfig = new Configuration();
    String currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
    userOverrideBlankConfig.set(
        "fs.gs.auth.impersonation.service.account", "static-sa@proj.iam.gserviceaccount.com");
    userOverrideBlankConfig.set(
        "fs.gs.auth.impersonation.service.account.for.user." + currentUser, "   ");

    assertThrows(
        IllegalArgumentException.class,
        () -> AnalyticsCoreConfigMapper.mapConfigs(userOverrideBlankConfig, "fs.gs."));
  }

  @Test
  public void mapConfigs_fallsBackToGoogleCloudPrefixWhenFsGsUnset() {
    Configuration config = new Configuration();
    config.set("google.cloud.auth.type", "APPLICATION_DEFAULT");
    config.set("google.cloud.proxy.address", "base-proxy:8080");
    config.set("google.cloud.http.read-timeout", "20s");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "APPLICATION_DEFAULT",
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY,
            "base-proxy:8080",
            "fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY,
            "20000");
  }

  @Test
  public void mapConfigs_connectorKeySet_overridesAnalyticsCoreSpelledKeys() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "UNAUTHENTICATED");
    config.set("fs.gs.proxy.address", "connector-proxy:3128");
    config.set("fs.gs.http.read-timeout", "10s");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY, "SERVICE_ACCOUNT_JSON_KEYFILE");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY, "analytics-core-proxy:9090");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY, "1");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "UNAUTHENTICATED",
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_ADDRESS_KEY,
            "connector-proxy:3128",
            "fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY,
            "10000");
  }

  @Test
  public void mapConfigs_analyticsCoreSpelledAuthKeysSetDirectly_areDropped() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "ACCESS_TOKEN_PROVIDER");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY, "SERVICE_ACCOUNT_JSON_KEYFILE");
    config.set(
        "fs.gs." + AnalyticsCoreConfigMapper.SERVICE_ACCOUNT_JSON_KEYFILE_KEY, "/path/to/sa.json");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.PROXY_PASSWORD_KEY, "raw-proxy-password");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.SERVICE_ACCOUNT_JSON_KEYFILE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.PROXY_PASSWORD_KEY);
  }

  @Test
  public void mapConfigs_accessTokenProvider_omitsAnalyticsCoreIdentityKeys() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "ACCESS_TOKEN_PROVIDER");
    config.set("fs.gs.auth.impersonation.service.account", "sa@proj.iam.gserviceaccount.com");
    config.set("fs.gs.token.server.url", "https://token.example/token");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.IMPERSONATION_SERVICE_ACCOUNT_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.TOKEN_SERVER_URI_KEY);
  }

  @Test
  public void mapConfigs_delegationTokenBindingSet_omitsAnalyticsCoreIdentityKeys() {
    Configuration config = new Configuration();
    config.set(
        GoogleHadoopFileSystemConfiguration.DELEGATION_TOKEN_BINDING_CLASS.getKey(),
        TestDelegationTokenBindingImpl.class.getName());
    config.set("fs.gs.auth.impersonation.service.account", "sa@proj.iam.gserviceaccount.com");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs." + AnalyticsCoreConfigMapper.AUTH_TYPE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.IMPERSONATION_SERVICE_ACCOUNT_KEY);
  }

  private static Configuration createTransportConfiguration() {
    Configuration config = new Configuration();
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_UNIVERSE_DOMAIN.getKey(), "my-universe.test");
    config.set("fs.gs.proxy.address", "proxy-host:1234");
    config.set("fs.gs.proxy.username", "proxy-user");
    config.set("fs.gs.proxy.password", "proxy-password");
    return config;
  }

  private Configuration createTestConfiguration() {
    Configuration config = new Configuration();
    config.set(GoogleHadoopFileSystemConfiguration.GCS_PROJECT_ID.getKey(), "my-project");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_PROJECT_ID.getKey(), "user-project");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "AUTO");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_ROOT_URL.getKey(), "http://emulator:8080/");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_THREADS.getKey(), "10");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_RANGE_MIN_SEEK.getKey(), "1024");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_MERGED_RANGE_MAX_SIZE.getKey(),
        "2048");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(), "RANDOM");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(), "50");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(),
        "100");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_FADVISE_REQUEST_TRACK_COUNT.getKey(), "5");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey(),
        "33554432");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey(), "CHUNK_UPLOAD");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_COUNT.getKey(), "5");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_CAPACITY.getKey(), "16777216");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey(), "ALWAYS");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_NAME_PREFIX.getKey(), "prefix-");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey(), "my-csek-key");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_WRITE_ROLLING_CHECKSUM_ENABLE.getKey(), "true");
    config.set(GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.getKey(), "7");
    config.set("fs.gs.client.type", "STORAGE_CLIENT");
    return config;
  }

  @Test
  public void mapConfigs_mapsChecksumValidationEnabled() {
    Configuration config = new Configuration();

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_WRITE_ROLLING_CHECKSUM_ENABLE.getKey(), "false");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.CHECKSUM_VALIDATION_ENABLED_KEY))
        .isEqualTo("false");

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_WRITE_ROLLING_CHECKSUM_ENABLE.getKey(), "true");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.CHECKSUM_VALIDATION_ENABLED_KEY))
        .isEqualTo("true");
  }

  @Test
  public void mapConfigs_mapsTemporaryPathsOrFallback() {
    Configuration config = new Configuration();

    // Fallback to hadoop.tmp.dir
    config.set("hadoop.tmp.dir", "/hadoop/tmp");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.TEMPORARY_PATHS_KEY))
        .isEqualTo("/hadoop/tmp");

    // Override with fs.gs.write.temporary.dirs
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_WRITE_TEMPORARY_FILES_PATH.getKey(),
        "/gcs/tmp1,/gcs/tmp2");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.TEMPORARY_PATHS_KEY))
        .isEqualTo("/gcs/tmp1,/gcs/tmp2");
  }

  @Test
  public void mapConfigs_normalizesUploadType() {
    Configuration config = new Configuration();

    config.set(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey(), "chunk-upload");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_TYPE_KEY))
        .isEqualTo("CHUNK_UPLOAD");

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey(),
        "parallel-composite-upload");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_TYPE_KEY))
        .isEqualTo("PARALLEL_COMPOSITE_UPLOAD");

    // Invalid value falls back to default CHUNK_UPLOAD
    config.set(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey(), "invalid-type");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.UPLOAD_TYPE_KEY))
        .isEqualTo("CHUNK_UPLOAD");
  }

  @Test
  public void mapConfigs_mapsRequesterPaysProjectIdConditionally() {
    Configuration config = new Configuration();
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_PROJECT_ID.getKey(), "user-project");

    // Mode is not set (defaults to DISABLED) -> should NOT map project ID
    Map<String, String> mappedDefault = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    assertThat(mappedDefault.containsKey("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isFalse();
    // But it should still remove the source key from result if it was there
    assertThat(
            mappedDefault.containsKey(
                GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_PROJECT_ID.getKey()))
        .isFalse();

    // Mode is DISABLED explicitly -> should NOT map project ID
    config.set(GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "DISABLED");
    Map<String, String> mappedDisabled = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    assertThat(mappedDisabled.containsKey("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isFalse();

    // Mode is AUTO -> should map project ID
    config.set(GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "AUTO");
    Map<String, String> mappedAuto = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    assertThat(mappedAuto.get("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isEqualTo("user-project");

    // Mode is ENABLED -> should map project ID
    config.set(GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "ENABLED");
    Map<String, String> mappedEnabled = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    assertThat(mappedEnabled.get("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isEqualTo("user-project");

    // Fallback to fs.gs.project.id when fs.gs.requester.pays.project.id is not set
    Configuration fallbackConfig = new Configuration();
    fallbackConfig.set(GoogleHadoopFileSystemConfiguration.GCS_PROJECT_ID.getKey(), "my-project");

    fallbackConfig.set(
        GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "AUTO");
    Map<String, String> mappedFallbackAuto =
        AnalyticsCoreConfigMapper.mapConfigs(fallbackConfig, "fs.gs.");
    assertThat(mappedFallbackAuto.get("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isEqualTo("my-project");

    fallbackConfig.set(
        GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "ENABLED");
    Map<String, String> mappedFallbackEnabled =
        AnalyticsCoreConfigMapper.mapConfigs(fallbackConfig, "fs.gs.");
    assertThat(mappedFallbackEnabled.get("fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isEqualTo("my-project");

    fallbackConfig.set(
        GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(), "DISABLED");
    Map<String, String> mappedFallbackDisabled =
        AnalyticsCoreConfigMapper.mapConfigs(fallbackConfig, "fs.gs.");
    assertThat(
            mappedFallbackDisabled.containsKey(
                "fs.gs." + AnalyticsCoreConfigMapper.USER_PROJECT_KEY))
        .isFalse();
  }

  @Test
  public void mapConfigs_normalizesPcuPartFileCleanupType() {
    Configuration config = new Configuration();

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey(), "on-success");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.PCU_PART_FILE_CLEANUP_TYPE_KEY))
        .isEqualTo("ON_SUCCESS");

    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey(), "always");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.PCU_PART_FILE_CLEANUP_TYPE_KEY))
        .isEqualTo("ALWAYS");

    // Invalid value falls back to default ALWAYS
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey(),
        "invalid-cleanup");
    assertThat(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.")
                .get("fs.gs." + AnalyticsCoreConfigMapper.PCU_PART_FILE_CLEANUP_TYPE_KEY))
        .isEqualTo("ALWAYS");
  }

  @Test
  public void mapConfigs_defaultClientType_mapsToHttpProtocol() {
    Configuration config = new Configuration();

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.HTTP.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_httpApiClient_ignoresBidiAndMapsToHttpProtocol() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.HTTP_API_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    // Bidi is only effective with STORAGE_CLIENT, matching the legacy client.
    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.HTTP.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_storageClient_mapsToGrpcProtocol() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.GRPC.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_storageClient_grpcWriteFlagDoesNotAffectProtocol() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(GoogleHadoopFileSystemConfiguration.GCS_GRPC_WRITE_ENABLE.getKey(), false);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.GRPC.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_storageClientWithBidi_mapsToBidiProtocolAndEnablesBidiWrites() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.BIDI.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "true");
  }

  @Test
  public void mapConfigs_bidiProtocol_mapsFinalizeOnClose() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE.getKey(),
        true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsEntry(
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_FINALIZE_ON_CLOSE_KEY, "true");
    assertThat(mapped)
        .doesNotContainKey(
            GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE
                .getKey());
  }

  @Test
  public void mapConfigs_bidiClientTimeout_isNotMappedToAnalyticsCoreReadTimeout() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);
    config.setInt(
        GoogleHadoopFileSystemConfiguration.GCS_BIDI_CLIENT_INITIALIZATION_TIMEOUT.getKey(), 45);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).doesNotContainKey("fs.gs.analytics-core.read.bidi.timeout-seconds");
  }

  @Test
  public void mapConfigs_bidiOptionsUnset_leavesAnalyticsCoreDefaults() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).doesNotContainKey("fs.gs.analytics-core.read.bidi.timeout-seconds");
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_FINALIZE_ON_CLOSE_KEY);
  }

  @Test
  public void mapConfigs_bidiWritesDisabled_dropsFinalizeOnClose() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE.getKey(),
        true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY))
        .isEqualTo(Protocol.GRPC.name());
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_FINALIZE_ON_CLOSE_KEY);
  }

  @Test
  public void mapConfigs_removesTransportSourceKeys() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .doesNotContainKey(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey());
    assertThat(mapped)
        .doesNotContainKey(
            GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey());
  }

  @Test
  public void mapConfigs_connectorTransportOverridesPassedThroughProtocol() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.HTTP_API_CLIENT);
    config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, "GRPC");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.HTTP.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_bidiProtocol_explicitBidiWriteDisabled_isHonored() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);
    config.set("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY, "false");
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE.getKey(),
        true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.BIDI.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_FINALIZE_ON_CLOSE_KEY);
  }

  @Test
  public void mapConfigs_connectorTransportUnset_honorsPassedThroughProtocol() {
    Configuration config = new Configuration();
    config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, "BIDI");
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE.getKey(),
        true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            Protocol.BIDI.name(),
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "true",
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_FINALIZE_ON_CLOSE_KEY,
            "true");
  }

  @Test
  public void mapConfigs_connectorTransportUnset_parsesPassedThroughProtocolCaseInsensitively() {
    Configuration config = new Configuration();
    config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, " bidi ");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            " bidi ",
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "true");
  }

  @Test
  public void mapConfigs_connectorTransportUnset_keepsUnknownPassedThroughProtocol() {
    Configuration config = new Configuration();
    config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, "CARRIER_PIGEON");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY,
            "CARRIER_PIGEON",
            "fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY,
            "false");
  }

  @Test
  public void mapConfigs_transportMapping_isParsedByAnalyticsCore() {
    Configuration config = new Configuration();
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);
    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE.getKey(),
        true);

    GcsFileSystemOptions options =
        GcsFileSystemOptions.createFromOptions(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."), "fs.gs.");

    GcsClientOptions clientOptions = options.getGcsClientOptions();
    assertThat(clientOptions.getProtocol()).isEqualTo(Protocol.BIDI);
    assertThat(clientOptions.getGcsWriteOptions().isBidiWriteEnabled()).isTrue();
    assertThat(clientOptions.getGcsWriteOptions().isBidiFinalizeOnClose()).isTrue();
  }

  @Test
  public void mapConfigs_authMapping_isParsedByAnalyticsCore() {
    Configuration config = new Configuration();
    config.set("fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE");
    config.set("fs.gs.auth.service.account.json.keyfile", "/path/to/key.json");
    config.set("fs.gs.auth.impersonation.service.account", "sa@proj.iam.gserviceaccount.com");
    config.set("fs.gs.proxy.address", "proxy-host:1234");
    config.set("fs.gs.http.connect-timeout", "30s");
    config.set("fs.gs.http.read-timeout", "10s");

    GcsAuthOptions authOptions =
        GcsFileSystemOptions.createFromOptions(
                AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."), "fs.gs.")
            .getGcsAuthOptions();

    assertThat(authOptions.getAuthType())
        .isEqualTo(Optional.of(AuthType.SERVICE_ACCOUNT_JSON_KEYFILE));
    assertThat(authOptions.getServiceAccountJsonKeyfile())
        .isEqualTo(Optional.of("/path/to/key.json"));
    assertThat(authOptions.getImpersonationServiceAccount())
        .isEqualTo(Optional.of("sa@proj.iam.gserviceaccount.com"));
    assertThat(authOptions.getProxyAddress()).isEqualTo(Optional.of("proxy-host:1234"));
    assertThat(authOptions.getHttpConnectTimeout()).isEqualTo(Duration.ofSeconds(30));
    assertThat(authOptions.getHttpReadTimeout()).isEqualTo(Duration.ofSeconds(10));
  }

  @Test
  public void toProtocol_resolvesProtocolFromClientTypeAndBidiFlag() {
    Configuration config = new Configuration();
    assertThat(AnalyticsCoreConfigMapper.toProtocol(config)).isEqualTo(Protocol.HTTP);

    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    assertThat(AnalyticsCoreConfigMapper.toProtocol(config)).isEqualTo(Protocol.GRPC);

    config.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), true);
    assertThat(AnalyticsCoreConfigMapper.toProtocol(config)).isEqualTo(Protocol.BIDI);
  }

  @Test
  public void mapConfigs_httpProtocol_maxRetryUnset_addsNoRetryKeys() {
    Configuration config = new Configuration(false);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet()).containsNoneIn(ALL_RETRY_KEYS);
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    assertThat(options.getGcsClientOptions().getGcsRetryOptions().hasOverrides()).isFalse();
  }

  @Test
  public void mapConfigs_httpProtocol_maxRetrySet_mapsMaxAttemptsAndApiaryTotalTimeout() {
    Configuration config = new Configuration(false);
    config.setInt(HTTP_MAX_RETRY, 10);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsAtLeast(RETRY_MAX_ATTEMPTS, "11", RETRY_TOTAL_TIMEOUT_MS, "1800000");
    assertThat(mapped.keySet())
        .containsNoneOf(
            HTTP_MAX_RETRY, RETRY_INITIAL_DELAY_MS, RETRY_DELAY_MULTIPLIER, RETRY_MAX_DELAY_MS);

    GcsRetryOptions retryOptions =
        GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.")
            .getGcsClientOptions()
            .getGcsRetryOptions();
    assertThat(retryOptions.getMaxAttempts()).isEqualTo(Optional.of(11));
    assertThat(retryOptions.getTotalTimeout())
        .isEqualTo(
            Optional.of(
                Duration.ofMillis(AnalyticsCoreConfigMapper.APIARY_MAX_RETRY_ELAPSED_TIME_MS)));
    assertThat(retryOptions.getInitialRetryDelay()).isEqualTo(Optional.empty());
    assertThat(retryOptions.getRetryDelayMultiplier()).isEqualTo(Optional.empty());
    assertThat(retryOptions.getMaxRetryDelay()).isEqualTo(Optional.empty());

    // The backoff delays stay at the java-storage defaults.
    RetrySettings sdkDefaults = StorageOptions.getDefaultRetrySettings();
    RetrySettings applied = retryOptions.applyTo(sdkDefaults);
    assertThat(applied.getMaxAttempts()).isEqualTo(11);
    assertThat(applied.getTotalTimeoutDuration()).isEqualTo(Duration.ofMinutes(30));
    assertThat(applied.getInitialRetryDelayDuration())
        .isEqualTo(sdkDefaults.getInitialRetryDelayDuration());
    assertThat(applied.getRetryDelayMultiplier()).isEqualTo(sdkDefaults.getRetryDelayMultiplier());
    assertThat(applied.getMaxRetryDelayDuration())
        .isEqualTo(sdkDefaults.getMaxRetryDelayDuration());
  }

  @Test
  public void mapConfigs_httpProtocol_zeroMaxRetry_mapsToSingleAttemptWithoutRaisingTimeout() {
    Configuration config = new Configuration(false);
    config.setInt(HTTP_MAX_RETRY, 0);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get(RETRY_MAX_ATTEMPTS)).isEqualTo("1");
    assertThat(mapped).doesNotContainKey(RETRY_TOTAL_TIMEOUT_MS);

    GcsRetryOptions retryOptions =
        GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.")
            .getGcsClientOptions()
            .getGcsRetryOptions();
    RetrySettings sdkDefaults = StorageOptions.getDefaultRetrySettings();
    RetrySettings applied = retryOptions.applyTo(sdkDefaults);
    assertThat(applied.getMaxAttempts()).isEqualTo(1);
    assertThat(applied.getTotalTimeoutDuration()).isEqualTo(sdkDefaults.getTotalTimeoutDuration());
  }

  @Test
  public void mapConfigs_httpProtocol_whitespacePaddedMaxRetry_isParsed() {
    Configuration config = new Configuration(false);
    config.set(HTTP_MAX_RETRY, " 3 ");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get(RETRY_MAX_ATTEMPTS)).isEqualTo("4");
  }

  @Test
  public void mapConfigs_httpProtocol_maxIntMaxRetry_doesNotOverflowAndIsRejectedDownstream() {
    Configuration config = new Configuration(false);
    config.setInt(HTTP_MAX_RETRY, Integer.MAX_VALUE);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.get(RETRY_MAX_ATTEMPTS)).isEqualTo("2147483648");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsFileSystemOptions.createFromOptions(mapped, "fs.gs."));
    assertThat(e).hasMessageThat().contains("Integer.MAX_VALUE");
  }

  @Test
  public void mapConfigs_httpProtocol_invalidOrNegativeMaxRetry_throwsNamingConnectorKey() {
    for (String invalid : new String[] {"-1", "-5", "abc", "", "   "}) {
      Configuration config = new Configuration(false);
      config.set(HTTP_MAX_RETRY, invalid);

      IllegalArgumentException e =
          assertThrows(
              "value: '" + invalid + "'",
              IllegalArgumentException.class,
              () -> AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."));

      assertThat(e).hasMessageThat().contains(HTTP_MAX_RETRY);
    }
  }

  @Test
  public void mapConfigs_httpProtocol_maxRetrySet_overridesPassedThroughMaxAttemptsOnly() {
    Configuration config = new Configuration(false);
    config.setInt(HTTP_MAX_RETRY, 3);
    config.set(RETRY_MAX_ATTEMPTS, "99");
    config.set(RETRY_TOTAL_TIMEOUT_MS, "120000");
    config.set(RETRY_INITIAL_DELAY_MS, "500");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped)
        .containsAtLeast(
            RETRY_MAX_ATTEMPTS,
            "4",
            RETRY_TOTAL_TIMEOUT_MS,
            "120000",
            RETRY_INITIAL_DELAY_MS,
            "500");
    assertThat(mapped.keySet()).containsNoneOf(RETRY_DELAY_MULTIPLIER, RETRY_MAX_DELAY_MS);
  }

  @Test
  public void mapConfigs_httpProtocol_maxRetrySet_blankPassedThroughTotalTimeout_isReplaced() {
    Configuration config = new Configuration(false);
    config.setInt(HTTP_MAX_RETRY, 3);
    config.set(RETRY_TOTAL_TIMEOUT_MS, "   ");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsEntry(RETRY_TOTAL_TIMEOUT_MS, "1800000");
  }

  @Test
  public void mapConfigs_httpProtocol_maxRetryUnset_leavesPassedThroughRetryKeysUntouched() {
    // A pass-through max-delay-ms equal to java-storage's default initial delay (1000 ms) must
    // remain valid.
    Configuration config = new Configuration(false);
    config.set(RETRY_MAX_DELAY_MS, "1000");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsEntry(RETRY_MAX_DELAY_MS, "1000");
    assertThat(mapped.keySet())
        .containsNoneOf(
            RETRY_MAX_ATTEMPTS,
            RETRY_INITIAL_DELAY_MS,
            RETRY_DELAY_MULTIPLIER,
            RETRY_TOTAL_TIMEOUT_MS);

    GcsRetryOptions retryOptions =
        GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.")
            .getGcsClientOptions()
            .getGcsRetryOptions();
    RetrySettings applied = retryOptions.applyTo(StorageOptions.getDefaultRetrySettings());
    assertThat(applied.getMaxRetryDelayDuration()).isEqualTo(Duration.ofSeconds(1));
  }

  @Test
  public void mapConfigs_passedThroughHttpProtocol_maxRetrySet_isMapped() {
    Configuration config = new Configuration(false);
    config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, " http ");
    config.setInt(HTTP_MAX_RETRY, 2);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).containsAtLeast(RETRY_MAX_ATTEMPTS, "3", RETRY_TOTAL_TIMEOUT_MS, "1800000");
  }

  @Test
  public void mapConfigs_grpcAndBidiProtocols_ignoreAndDropMaxRetry() {
    for (boolean bidi : new boolean[] {false, true}) {
      Configuration config = new Configuration(false);
      config.setEnum(
          GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
      config.setBoolean(
          GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), bidi);
      config.setInt(HTTP_MAX_RETRY, 4);

      Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

      assertThat(mapped).doesNotContainKey(HTTP_MAX_RETRY);
      assertThat(mapped.keySet()).containsNoneIn(ALL_RETRY_KEYS);
      GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
      assertThat(options.getGcsClientOptions().getGcsRetryOptions().hasOverrides()).isFalse();
    }
  }

  @Test
  public void mapConfigs_nonHttpPassedThroughProtocols_keepOnlyPassedThroughRetryKeys() {
    for (String passedProtocol : new String[] {"GRPC", "BIDI", "CARRIER_PIGEON"}) {
      Configuration config = new Configuration(false);
      config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, passedProtocol);
      config.setInt(HTTP_MAX_RETRY, 4);
      config.set(RETRY_MAX_ATTEMPTS, "8");

      Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

      assertThat(mapped).containsEntry(RETRY_MAX_ATTEMPTS, "8");
      assertThat(mapped.keySet())
          .containsNoneOf(
              HTTP_MAX_RETRY,
              RETRY_INITIAL_DELAY_MS,
              RETRY_DELAY_MULTIPLIER,
              RETRY_MAX_DELAY_MS,
              RETRY_TOTAL_TIMEOUT_MS);
    }
  }

  @Test
  public void
      mapConfigs_readDefaults_httpProtocolParsesSafelyWithoutOverridingInplaceOrFooterCache() {
    Configuration config = new Configuration(/* loadDefaults= */ false);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    GcsReadOptions readOptions = options.getGcsClientOptions().getGcsReadOptions();
    GcsCacheOptions cacheOptions = options.getGcsCacheOptions();

    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY);
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.FOOTER_CACHE_ENABLED_KEY);
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY);

    assertThat(readOptions.getChunkSize()).isEqualTo(Optional.of(0));
    assertThat(readOptions.getFooterPrefetchSizeSmallFile()).isEqualTo(256 * 1024);
    assertThat(readOptions.getInplaceSeekLimit()).isEqualTo(128 * 1024);
    assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(128 * 1024);
    assertThat(cacheOptions.isFooterCacheEnabled()).isFalse();
    assertThat(options.getReadThreadCount())
        .isEqualTo(
            GoogleHadoopFileSystemConfiguration.defaultVectoredReadThreadCount(
                Runtime.getRuntime().availableProcessors()));
  }

  @Test
  public void mapConfigs_readDefaults_grpcAndBidiApply4KiBRandomReadMinRequestSize() {
    for (boolean bidi : new boolean[] {false, true}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.setEnum(
          GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
      config.setBoolean(
          GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey(), bidi);

      Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
      GcsReadOptions readOptions =
          GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.")
              .getGcsClientOptions()
              .getGcsReadOptions();

      assertThat(mapped)
          .containsEntry("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY, "4096");
      assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(4096);
      assertThat(readOptions.getChunkSize()).isEqualTo(Optional.of(0));
    }

    for (String passedProtocol : new String[] {"GRPC", "BIDI"}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.set("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY, passedProtocol);

      Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

      assertThat(mapped)
          .containsEntry("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY, "4096");
    }
  }

  @Test
  public void mapConfigs_readDefaults_explicitConnectorKeysOverrideDefaults() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setInt(GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_THREADS.getKey(), 64);
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(), "2m");
    config.set(
        GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(), "512k");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    GcsReadOptions readOptions = options.getGcsClientOptions().getGcsReadOptions();

    assertThat(options.getReadThreadCount()).isEqualTo(64);
    assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(2 * 1024 * 1024);
    assertThat(readOptions.getInplaceSeekLimit()).isEqualTo(512 * 1024);
  }

  @Test
  public void mapConfigs_readDefaults_explicitAnalyticsCoreKeysOverrideDefaults() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.set("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY, "32");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY, "65536");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.READ_CHUNK_SIZE_KEY, "8192");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY, "65536");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.FOOTER_CACHE_ENABLED_KEY, "true");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    GcsReadOptions readOptions = options.getGcsClientOptions().getGcsReadOptions();

    assertThat(options.getReadThreadCount()).isEqualTo(32);
    assertThat(readOptions.getFooterPrefetchSizeSmallFile()).isEqualTo(65536);
    assertThat(readOptions.getChunkSize()).isEqualTo(Optional.of(8192));
    assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(65536);
    assertThat(options.getGcsCacheOptions().isFooterCacheEnabled()).isTrue();
  }

  @Test
  public void mapConfigs_readDefaults_blankAnalyticsCoreValuesFallBackToDefaults() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setEnum(
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.set("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY, "   ");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY, "");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.READ_CHUNK_SIZE_KEY, " \t ");
    config.set("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY, "  ");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    GcsReadOptions readOptions = options.getGcsClientOptions().getGcsReadOptions();

    assertThat(options.getReadThreadCount())
        .isEqualTo(
            GoogleHadoopFileSystemConfiguration.defaultVectoredReadThreadCount(
                Runtime.getRuntime().availableProcessors()));
    assertThat(readOptions.getFooterPrefetchSizeSmallFile()).isEqualTo(256 * 1024);
    assertThat(readOptions.getChunkSize()).isEqualTo(Optional.of(0));
    assertThat(readOptions.getRandomReadMinRequestSize()).isEqualTo(4096);
  }

  @Test
  public void mapConfigs_directoryOpsDisabled_stripsDirectoryAndBatchKeysWithoutBreakingOptions() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setBoolean("fs.gs.hierarchical.namespace.folders.enable", false);
    config.setBoolean("fs.gs.status.parallel.enable", false);
    config.setBoolean("fs.gs.create.items.conflict.check.enable", false);
    config.setBoolean("fs.gs.implicit.dir.repair.enable", false);
    config.setBoolean("fs.gs.bucket.delete.enable", true);
    // Valid in gcsio (^(.+/)?<p>$), invalid when Analytics Core wraps as ^(?:.+/)?(?:<p>)$.
    config.set("fs.gs.marker.file.pattern", "(?x)_SUCCESS #comment");
    // Out-of-bounds / hex batch configs tolerated on legacy gcsio clusters must not break
    // read/write-only Analytics Core clusters when directory operations are disabled.
    config.set("fs.gs.batch.threads", "2048");
    config.set("fs.gs.max.requests.per.batch", "0");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs.analytics.core.directory.operations.enable",
            "fs.gs.hierarchical.namespace.folders.enable",
            "fs.gs.status.parallel.enable",
            "fs.gs.create.items.conflict.check.enable",
            "fs.gs.implicit.dir.repair.enable",
            "fs.gs.bucket.delete.enable",
            "fs.gs.marker.file.pattern",
            "fs.gs." + AnalyticsCoreConfigMapper.HNS_API_ENABLED_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.METADATA_LOOKUP_PARALLEL_ENABLED_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.CREATE_ITEMS_CONFLICT_CHECK_ENABLE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.AUTO_REPAIR_IMPLICIT_DIRECTORIES_ENABLE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.BUCKET_DELETE_ENABLE_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.MARKER_FILE_PATTERN_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.BATCH_THREADS_KEY,
            "fs.gs." + AnalyticsCoreConfigMapper.MAX_REQUESTS_PER_BATCH_KEY);

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    assertThat(options.getMarkerFilePattern()).isEqualTo(Optional.empty());
    assertThat(options.getGcsClientOptions().getBatchThreads()).isEqualTo(15);
    assertThat(options.getGcsClientOptions().getMaxRequestsPerBatch()).isEqualTo(15);
  }

  @Test
  public void
      mapConfigs_directoryOpsEnabled_mapsSixDirectoryKeysAndKeepsAcRecursiveDeleteDefault() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    config.setBoolean("fs.gs.hierarchical.namespace.folders.enable", false);
    config.setBoolean("fs.gs.hierarchical.namespace.folders.optimization.enable", false);
    config.setBoolean("fs.gs.status.parallel.enable", false);
    config.setBoolean("fs.gs.create.items.conflict.check.enable", false);
    config.setBoolean("fs.gs.implicit.dir.repair.enable", false);
    config.setBoolean("fs.gs.bucket.delete.enable", true);
    config.set("fs.gs.marker.file.pattern", "_SUCCESS");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");

    assertThat(mapped).doesNotContainKey("fs.gs.analytics.core.directory.operations.enable");
    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.HNS_API_ENABLED_KEY,
            "false",
            "fs.gs." + AnalyticsCoreConfigMapper.METADATA_LOOKUP_PARALLEL_ENABLED_KEY,
            "false",
            "fs.gs." + AnalyticsCoreConfigMapper.CREATE_ITEMS_CONFLICT_CHECK_ENABLE_KEY,
            "false",
            "fs.gs." + AnalyticsCoreConfigMapper.AUTO_REPAIR_IMPLICIT_DIRECTORIES_ENABLE_KEY,
            "false",
            "fs.gs." + AnalyticsCoreConfigMapper.BUCKET_DELETE_ENABLE_KEY,
            "true",
            "fs.gs." + AnalyticsCoreConfigMapper.MARKER_FILE_PATTERN_KEY,
            "_SUCCESS");
    assertThat(mapped.keySet())
        .containsNoneOf(
            "fs.gs.hierarchical.namespace.folders.enable",
            "fs.gs.status.parallel.enable",
            "fs.gs.create.items.conflict.check.enable",
            "fs.gs.implicit.dir.repair.enable",
            "fs.gs.bucket.delete.enable",
            "fs.gs.marker.file.pattern");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");
    assertThat(options.isHnsApiEnabled()).isFalse();
    assertThat(options.isMetadataLookupParallelEnabled()).isFalse();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isFalse();
    assertThat(options.isAutoRepairImplicitDirectoriesEnabled()).isFalse();
    assertThat(options.isBucketDeleteEnabled()).isTrue();
    assertThat(options.getMarkerFilePattern().isPresent()).isTrue();
    assertThat(options.getMarkerFilePattern().get().matcher("part/_SUCCESS").matches()).isTrue();
    // Explicit Analytics Core-only key keeps its built-in default (true).
    assertThat(options.isHnsRecursiveDeleteEnabled()).isTrue();
  }

  @Test
  public void
      mapConfigs_directoryOpsEnabled_nativeAcKeysPassThroughAndConnectorKeysTakePrecedence() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    config.setBoolean("fs.gs.analytics-core.hierarchical.namespace.recursive-delete.enable", false);
    config.setBoolean("fs.gs.analytics-core.metadata.lookup.parallel.enable", false);
    config.setBoolean("fs.gs.analytics-core.bucket.delete.enable", false);
    config.setBoolean("fs.gs.bucket.delete.enable", true);

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.");

    assertThat(options.isHnsRecursiveDeleteEnabled()).isFalse();
    assertThat(options.isMetadataLookupParallelEnabled()).isFalse();
    // Connector key overrides native Analytics Core key when both are set.
    assertThat(options.isBucketDeleteEnabled()).isTrue();
  }

  @Test
  public void mapConfigs_directoryOpsEnabled_normalizesHexAndClampsBatchThreads() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    config.set("fs.gs.batch.threads", "0x10");
    config.set("fs.gs.max.requests.per.batch", "0x20");

    Map<String, String> mapped = AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs.");
    assertThat(mapped)
        .containsAtLeast(
            "fs.gs." + AnalyticsCoreConfigMapper.BATCH_THREADS_KEY,
            "16",
            "fs.gs." + AnalyticsCoreConfigMapper.MAX_REQUESTS_PER_BATCH_KEY,
            "32");

    GcsClientOptions clientOptions =
        GcsFileSystemOptions.createFromOptions(mapped, "fs.gs.").getGcsClientOptions();
    assertThat(clientOptions.getBatchThreads()).isEqualTo(16);
    assertThat(clientOptions.getMaxRequestsPerBatch()).isEqualTo(32);

    // batch.threads > 1024 clamps to 1024; max.requests.per.batch > 100 is clamped to 100 by AC.
    Configuration highConfig = new Configuration(/* loadDefaults= */ false);
    highConfig.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    highConfig.setInt("fs.gs.batch.threads", 2048);
    highConfig.setInt("fs.gs.max.requests.per.batch", 250);

    Map<String, String> highMapped = AnalyticsCoreConfigMapper.mapConfigs(highConfig, "fs.gs.");
    assertThat(highMapped)
        .containsEntry("fs.gs." + AnalyticsCoreConfigMapper.BATCH_THREADS_KEY, "1024");
    assertThat(highMapped)
        .containsEntry("fs.gs." + AnalyticsCoreConfigMapper.MAX_REQUESTS_PER_BATCH_KEY, "250");
    GcsClientOptions highClientOptions =
        GcsFileSystemOptions.createFromOptions(highMapped, "fs.gs.").getGcsClientOptions();
    assertThat(highClientOptions.getBatchThreads()).isEqualTo(1024);
    assertThat(highClientOptions.getMaxRequestsPerBatch()).isEqualTo(100);
  }

  @Test
  public void mapConfigs_directoryOpsEnabled_rejectsInvalidOrOutOfRangeBatchConfigs() {
    for (String invalid : new String[] {"-1", "abc", ""}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
      config.set("fs.gs.batch.threads", invalid);

      IllegalArgumentException e =
          assertThrows(
              "batch.threads=" + invalid,
              IllegalArgumentException.class,
              () -> AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."));
      assertThat(e).hasMessageThat().contains("fs.gs.batch.threads");
    }

    for (String invalid : new String[] {"0", "-3", "xyz", ""}) {
      Configuration config = new Configuration(/* loadDefaults= */ false);
      config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
      config.set("fs.gs.max.requests.per.batch", invalid);

      IllegalArgumentException e =
          assertThrows(
              "max.requests.per.batch=" + invalid,
              IllegalArgumentException.class,
              () -> AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."));
      assertThat(e).hasMessageThat().contains("fs.gs.max.requests.per.batch");
    }
  }
}
