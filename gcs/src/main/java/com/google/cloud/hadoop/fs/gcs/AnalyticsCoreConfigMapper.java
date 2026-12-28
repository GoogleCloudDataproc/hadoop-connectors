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

import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.DELEGATION_TOKEN_BINDING_CLASS;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CONFIG_PREFIX;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Strings.isNullOrEmpty;

import com.google.cloud.gcs.analyticscore.client.GcsClientOptions.Protocol;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.hadoop.util.HadoopConfigurationProperty;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import com.google.cloud.hadoop.util.HttpTransportFactory;
import com.google.cloud.hadoop.util.RedactedString;
import com.google.cloud.hadoop.util.RequesterPaysOptions.RequesterPaysMode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.common.flogger.GoogleLogger;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.StringUtils.TraditionalBinaryPrefix;

/** Maps GCS Hadoop Connector configurations to GCS Analytics Core configurations. */
final class AnalyticsCoreConfigMapper {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  static final String PROJECT_ID_KEY = "project-id";
  static final String USER_PROJECT_KEY = "user-project";
  static final String SERVICE_HOST_KEY = "service.host";
  static final String CLIENT_PROTOCOL_KEY = "client.protocol";
  static final String READ_THREAD_COUNT_KEY = "analytics-core.read.thread.count";
  static final String MAX_MERGE_GAP_KEY = "analytics-core.read.vectored.range.merge-gap.max-bytes";
  static final String MAX_MERGE_SIZE_KEY =
      "analytics-core.read.vectored.range.merged-size.max-bytes";
  static final String USER_AGENT_KEY = "user-agent";
  static final String FILE_ACCESS_PATTERN_KEY = "analytics-core.read.file-access-pattern";
  static final String INPLACE_SEEK_LIMIT_KEY = "analytics-core.read.inplace-seek-limit-bytes";
  static final String RANDOM_READ_MIN_REQ_SIZE_KEY = "analytics-core.random-read.min-request-size";
  static final String ADAPTIVE_READ_SEQ_THRESHOLD_KEY =
      "analytics-core.adaptive-read.sequential-read-threshold";
  static final String UPLOAD_CHUNK_SIZE_KEY = "channel.write.chunk-size-bytes";
  static final String UPLOAD_TYPE_KEY = "channel.write.upload-type";
  static final String TEMPORARY_PATHS_KEY = "channel.write.temporary-paths";
  static final String PCU_BUFFER_COUNT_KEY = "channel.write.pcu.buffer.count";
  static final String PCU_BUFFER_CAPACITY_KEY = "channel.write.pcu.buffer.capacity-bytes";
  static final String PCU_PART_FILE_CLEANUP_TYPE_KEY = "channel.write.pcu.part-file.cleanup-type";
  static final String PCU_PART_FILE_NAME_PREFIX_KEY = "channel.write.pcu.part-file.name-prefix";
  static final String BIDI_WRITE_ENABLED_KEY = "channel.write.bidi.enabled";
  static final String BIDI_WRITE_FINALIZE_ON_CLOSE_KEY = "channel.write.bidi.finalize-on-close";
  static final String ENCRYPTION_KEY_KEY = "encryption-key";
  static final String DECRYPTION_KEY_KEY = "decryption-key";
  static final String CHECKSUM_VALIDATION_ENABLED_KEY = "channel.write.checksum-validation.enabled";
  static final String UNIVERSE_DOMAIN_KEY = "universe-domain";
  static final String AUTH_TYPE_KEY = "analytics-core.auth.type";
  static final String SERVICE_ACCOUNT_JSON_KEYFILE_KEY =
      "analytics-core.auth.service-account-json-keyfile";
  static final String WORKLOAD_IDENTITY_CREDENTIAL_CONFIG_FILE_KEY =
      "analytics-core.auth.workload-identity-federation.credential-config-file";
  static final String CLIENT_ID_KEY = "analytics-core.auth.client-id";
  static final String CLIENT_SECRET_KEY = "analytics-core.auth.client-secret";
  static final String REFRESH_TOKEN_KEY = "analytics-core.auth.refresh-token";
  static final String IMPERSONATION_SERVICE_ACCOUNT_KEY =
      "analytics-core.auth.impersonation-service-account";
  static final String TOKEN_SERVER_URI_KEY = "analytics-core.auth.token-server-uri";
  static final String PROXY_ADDRESS_KEY = "analytics-core.auth.proxy.address";
  static final String PROXY_USERNAME_KEY = "analytics-core.auth.proxy.username";
  static final String PROXY_PASSWORD_KEY = "analytics-core.auth.proxy.password";
  static final String HTTP_CONNECT_TIMEOUT_KEY = "analytics-core.auth.http.connect-timeout-ms";
  static final String HTTP_READ_TIMEOUT_KEY = "analytics-core.auth.http.read-timeout-ms";
  static final String RETRY_MAX_ATTEMPTS_KEY = "analytics-core.retry.max-attempts";
  static final String RETRY_TOTAL_TIMEOUT_MS_KEY = "analytics-core.retry.total-timeout-ms";
  static final String FOOTER_CACHE_ENABLED_KEY = "analytics-core.footer.cache.enabled";
  static final String SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY =
      "analytics-core.small-file.footer.prefetch.size-bytes";
  static final String READ_CHUNK_SIZE_KEY = "channel.read.chunk-size-bytes";
  static final String HNS_API_ENABLED_KEY = "analytics-core.hierarchical.namespace.enable";
  static final String METADATA_LOOKUP_PARALLEL_ENABLED_KEY =
      "analytics-core.metadata.lookup.parallel.enable";
  static final String CREATE_ITEMS_CONFLICT_CHECK_ENABLE_KEY =
      "analytics-core.create.items.conflict.check.enable";
  static final String AUTO_REPAIR_IMPLICIT_DIRECTORIES_ENABLE_KEY =
      "analytics-core.implicit.dir.repair.enable";
  static final String BUCKET_DELETE_ENABLE_KEY = "analytics-core.bucket.delete.enable";
  static final String MARKER_FILE_PATTERN_KEY = "analytics-core.marker.file.pattern";
  static final String BATCH_THREADS_KEY = "batch.threads";
  static final String MAX_REQUESTS_PER_BATCH_KEY = "max.requests.per.batch";

  /** Maximum batch threads accepted by Analytics Core {@code GcsClientOptions}. */
  static final int MAX_ANALYTICS_CORE_BATCH_THREADS = 1024;

  static final int DEFAULT_SMALL_FILE_FOOTER_PREFETCH_SIZE_BYTES = 256 * 1024;
  static final int DEFAULT_RANDOM_READ_MIN_REQUEST_SIZE_BYTES = 4 * 1024;
  static final int DEFAULT_READ_CHUNK_SIZE_BYTES = 0;

  /**
   * Maximum total elapsed time for Apiary HTTP retries (30 minutes, matching {@code
   * com.google.cloud.hadoop.util.RetryHttpInitializer}).
   */
  static final long APIARY_MAX_RETRY_ELAPSED_TIME_MS = 1_800_000L;

  private static final String WORKLOAD_IDENTITY_FEDERATION_VALUE = "WORKLOAD_IDENTITY_FEDERATION";

  /** Auth types whose credentials can use a custom token server URL. */
  private static final ImmutableSet<AuthenticationType> TOKEN_SERVER_URL_AUTH_TYPES =
      Sets.immutableEnumSet(
          AuthenticationType.APPLICATION_DEFAULT,
          AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE,
          AuthenticationType.USER_CREDENTIALS);

  private static final ImmutableList<String> KEY_PREFIXES =
      ImmutableList.copyOf(HadoopCredentialsConfiguration.getConfigKeyPrefixes(GCS_CONFIG_PREFIX));

  /**
   * Connector-spelled auth and proxy properties bound to {@code ["fs.gs", "google.cloud"]}.
   *
   * <p>Constructed as fresh instances rather than reusing the shared suffix constants in {@link
   * HadoopCredentialsConfiguration}, because {@code withPrefixes} mutates those shared instances.
   */
  private static final HadoopConfigurationProperty<AuthenticationType> AUTHENTICATION_TYPE =
      new HadoopConfigurationProperty<>(
              HadoopCredentialsConfiguration.AUTHENTICATION_TYPE_SUFFIX.getKey(),
              HadoopCredentialsConfiguration.AUTHENTICATION_TYPE_SUFFIX.getDefault())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<String> SERVICE_ACCOUNT_JSON_KEYFILE =
      new HadoopConfigurationProperty<String>(
              HadoopCredentialsConfiguration.SERVICE_ACCOUNT_JSON_KEYFILE_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<String>
      WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE =
          new HadoopConfigurationProperty<String>(
                  HadoopCredentialsConfiguration
                      .WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE_SUFFIX
                      .getKey())
              .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<String> AUTH_CLIENT_ID =
      new HadoopConfigurationProperty<String>(
              HadoopCredentialsConfiguration.AUTH_CLIENT_ID_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<RedactedString> AUTH_CLIENT_SECRET =
      new HadoopConfigurationProperty<RedactedString>(
              HadoopCredentialsConfiguration.AUTH_CLIENT_SECRET_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<RedactedString> AUTH_REFRESH_TOKEN =
      new HadoopConfigurationProperty<RedactedString>(
              HadoopCredentialsConfiguration.AUTH_REFRESH_TOKEN_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<String> TOKEN_SERVER_URL =
      new HadoopConfigurationProperty<String>(
              HadoopCredentialsConfiguration.TOKEN_SERVER_URL_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<String> PROXY_ADDRESS =
      new HadoopConfigurationProperty<String>(
              HadoopCredentialsConfiguration.PROXY_ADDRESS_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<RedactedString> PROXY_USERNAME =
      new HadoopConfigurationProperty<RedactedString>(
              HadoopCredentialsConfiguration.PROXY_USERNAME_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<RedactedString> PROXY_PASSWORD =
      new HadoopConfigurationProperty<RedactedString>(
              HadoopCredentialsConfiguration.PROXY_PASSWORD_SUFFIX.getKey())
          .withPrefixes(KEY_PREFIXES);

  private static final HadoopConfigurationProperty<Long> HTTP_READ_TIMEOUT =
      new HadoopConfigurationProperty<>(
              HadoopCredentialsConfiguration.READ_TIMEOUT_SUFFIX.getKey(),
              HadoopCredentialsConfiguration.READ_TIMEOUT_SUFFIX.getDefault())
          .withPrefixes(KEY_PREFIXES);

  @VisibleForTesting
  static final ImmutableMap<String, String> HADOOP_TO_ANALYTICS_CORE_KEY_MAPPINGS =
      ImmutableMap.<String, String>builder()
          .put(GoogleHadoopFileSystemConfiguration.GCS_PROJECT_ID.getKey(), PROJECT_ID_KEY)
          .put(GoogleHadoopFileSystemConfiguration.GCS_ROOT_URL.getKey(), SERVICE_HOST_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_THREADS.getKey(),
              READ_THREAD_COUNT_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_RANGE_MIN_SEEK.getKey(),
              MAX_MERGE_GAP_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_MERGED_RANGE_MAX_SIZE.getKey(),
              MAX_MERGE_SIZE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(),
              INPLACE_SEEK_LIMIT_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(),
              RANDOM_READ_MIN_REQ_SIZE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_FADVISE_REQUEST_TRACK_COUNT.getKey(),
              ADAPTIVE_READ_SEQ_THRESHOLD_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey(),
              FILE_ACCESS_PATTERN_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey(),
              UPLOAD_CHUNK_SIZE_KEY)
          .put(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey(), UPLOAD_TYPE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_COUNT.getKey(),
              PCU_BUFFER_COUNT_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_CAPACITY.getKey(),
              PCU_BUFFER_CAPACITY_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey(),
              PCU_PART_FILE_CLEANUP_TYPE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_NAME_PREFIX.getKey(),
              PCU_PART_FILE_NAME_PREFIX_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_APPENDABLE_OBJECTS_FINALIZE_BEFORE_CLOSE
                  .getKey(),
              BIDI_WRITE_FINALIZE_ON_CLOSE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_WRITE_ROLLING_CHECKSUM_ENABLE.getKey(),
              CHECKSUM_VALIDATION_ENABLED_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_UNIVERSE_DOMAIN.getKey(), UNIVERSE_DOMAIN_KEY)
          .build();

  /**
   * Directory and HNS connector keys translated only when {@code
   * fs.gs.analytics.core.directory.operations.enable} is {@code true}. Scoping these avoids eagerly
   * compiling legacy {@code fs.gs.marker.file.pattern} values on read/write-only clusters.
   * Analytics Core-only directory keys (such as {@code
   * analytics-core.hierarchical.namespace.recursive-delete.enable}) are intentionally omitted so
   * Analytics Core's built-in defaults apply unless explicitly overridden in native spelling.
   *
   * <p>TODO: Wire custom endpoint ({@code fs.gs.storage.root.url}), HTTP proxy ({@code
   * fs.gs.proxy.*}), and retry settings into {@code StorageControlSettings} in {@code
   * gcs-analytics-core} for HNS folder RPCs (matching the existing limitation in {@code
   * GoogleCloudStorageImpl.lazyGetStorageControlClient}).
   */
  @VisibleForTesting
  static final ImmutableMap<String, String> DIRECTORY_OPERATION_KEY_MAPPINGS =
      ImmutableMap.<String, String>builder()
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(),
              HNS_API_ENABLED_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_STATUS_PARALLEL_ENABLE.getKey(),
              METADATA_LOOKUP_PARALLEL_ENABLED_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_CREATE_ITEMS_CONFLICT_CHECK_ENABLE.getKey(),
              CREATE_ITEMS_CONFLICT_CHECK_ENABLE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_REPAIR_IMPLICIT_DIRECTORIES_ENABLE.getKey(),
              AUTO_REPAIR_IMPLICIT_DIRECTORIES_ENABLE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCE_BUCKET_DELETE_ENABLE.getKey(),
              BUCKET_DELETE_ENABLE_KEY)
          .put(
              GoogleHadoopFileSystemConfiguration.GCS_MARKER_FILE_PATTERN.getKey(),
              MARKER_FILE_PATTERN_KEY)
          .build();

  /**
   * Connector keys read with {@link Configuration#getLongBytes}, whose values may carry a binary
   * prefix (e.g. {@code 8m}, as set by Hadoop 3.5's {@code core-default.xml}) and must be converted
   * to a plain byte count before being handed to Analytics Core.
   *
   * <p>Keep in sync with the {@code getLongBytes} readers in {@link
   * GoogleHadoopFileSystemConfiguration}. Every key here must also be present in {@link
   * #HADOOP_TO_ANALYTICS_CORE_KEY_MAPPINGS} (enforced by a unit test). Keys read with {@code
   * getInt} (e.g. {@code fs.gs.vectored.read.threads}) are deliberately excluded, since the
   * connector itself rejects binary prefixes for them.
   *
   * <p>Note: Analytics Core 1.6.0 parses all of these options as {@code int}, so converted values
   * above {@link Integer#MAX_VALUE} (e.g. {@code 4g}) are rejected by Analytics Core even though
   * the connector accepts them as {@code long}.
   */
  @VisibleForTesting
  static final ImmutableSet<String> BYTE_SIZE_KEYS =
      ImmutableSet.of(
          GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_RANGE_MIN_SEEK.getKey(),
          GoogleHadoopFileSystemConfiguration.GCS_VECTORED_READ_MERGED_RANGE_MAX_SIZE.getKey(),
          GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_INPLACE_SEEK_LIMIT.getKey(),
          GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_MIN_RANGE_REQUEST_SIZE.getKey(),
          GoogleHadoopFileSystemConfiguration.GCS_OUTPUT_STREAM_UPLOAD_CHUNK_SIZE.getKey(),
          GoogleHadoopFileSystemConfiguration.GCS_PCU_BUFFER_CAPACITY.getKey());

  private AnalyticsCoreConfigMapper() {
    // Utility class
  }

  /**
   * Maps configurations from Hadoop Configuration to a map suitable for Analytics Core.
   *
   * <p>When a configuration flag is not explicitly set (or is blank) via either its mapped {@code
   * fs.gs.*} key or its native Analytics Core key, the connector supplies tuned read defaults for
   * {@code analytics-core.read.thread.count}, {@code
   * analytics-core.small-file.footer.prefetch.size-bytes} (256 KiB), {@code
   * channel.read.chunk-size-bytes} (0, bypassing the {@code java-storage} internal 2 MiB buffer),
   * and {@code analytics-core.random-read.min-request-size} (4 KiB on {@link Protocol#GRPC} and
   * {@link Protocol#BIDI}; {@link Protocol#HTTP} keeps Analytics Core's 128 KiB default to avoid
   * small-read HTTP request amplification). {@code analytics-core.read.inplace-seek-limit-bytes}
   * and {@code analytics-core.footer.cache.enabled} are intentionally left at Analytics Core's
   * built-in defaults (128 KiB and {@code false}, respectively) unless explicitly configured by the
   * user.
   *
   * <p>Auth and proxy settings are translated from their connector spelling ({@code fs.gs.auth.*},
   * {@code fs.gs.proxy.*}, {@code fs.gs.token.server.url}) to the {@code analytics-core.auth.*}
   * keys, resolving JCEKS secrets and impersonation the same way the connector does. Auth keys set
   * directly in the Analytics Core spelling are ignored. The HTTP timeouts are always mapped, so
   * Analytics Core uses the same timeouts as the connector.
   *
   * <p>When Analytics Core builds credentials and transports from these mapped keys instead of
   * {@link HadoopCredentialsConfiguration}, the following behavior differences apply:
   *
   * <ul>
   *   <li>{@code UNAUTHENTICATED} builds unauthenticated credentials instead of failing with a
   *       {@code NullPointerException}.
   *   <li>{@code fs.gs.token.server.url} uses the JVM default trust store instead of Google's
   *       bundled {@code google.p12} trust store. Empty or whitespace-only URLs are treated as
   *       unset, and {@code APPLICATION_DEFAULT} logs a warning if the resolved credential ignores
   *       the URL.
   *   <li>{@code fs.gs.http.connect-timeout} and {@code fs.gs.http.read-timeout} also apply to
   *       Analytics Core's HTTP data plane. Negative values fail at initialization on all Analytics
   *       Core paths, and values above {@link Integer#MAX_VALUE} ms fail on HTTP or Analytics Core
   *       credential transports.
   *   <li>Missing service-account keyfiles or Workload Identity Federation files throw {@link
   *       java.nio.file.NoSuchFileException} (an {@link IOException}) instead of {@link
   *       java.io.FileNotFoundException}.
   *   <li>Leading and trailing whitespace is trimmed from file paths, OAuth client secrets, refresh
   *       tokens, and proxy passwords.
   * </ul>
   *
   * @param config The Hadoop configuration.
   * @param prefix The prefix used for Analytics Core properties (e.g., "fs.gs.").
   * @return A map containing the mapped properties.
   */
  static Map<String, String> mapConfigs(Configuration config, String prefix) {
    Map<String, String> mappedProperties = config.getValByRegex("^" + prefix.replace(".", "\\."));

    // Direct mappings from Connector to Analytics Core
    HADOOP_TO_ANALYTICS_CORE_KEY_MAPPINGS.forEach(
        (hadoopKey, analyticsKey) ->
            mapAndRemoveSource(hadoopKey, mappedProperties, prefix + analyticsKey));

    mapDirectoryOperationConfigs(config, mappedProperties, prefix);

    // Handle requester pays project ID: when enabled, use fs.gs.requester.pays.project.id if set,
    // otherwise fallback to fs.gs.project.id
    String requesterPaysMode =
        config.get(
            GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getKey(),
            GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_MODE.getDefault().name());
    String requesterPaysProjectId =
        mappedProperties.remove(
            GoogleHadoopFileSystemConfiguration.GCS_REQUESTER_PAYS_PROJECT_ID.getKey());
    if (!RequesterPaysMode.DISABLED.name().equalsIgnoreCase(requesterPaysMode)) {
      if (requesterPaysProjectId == null || requesterPaysProjectId.isEmpty()) {
        requesterPaysProjectId =
            config.get(GoogleHadoopFileSystemConfiguration.GCS_PROJECT_ID.getKey());
      }
      if (requesterPaysProjectId != null && !requesterPaysProjectId.isEmpty()) {
        mappedProperties.put(prefix + USER_PROJECT_KEY, requesterPaysProjectId);
      }
    }

    // Handle temporary paths: use fs.gs.write.temporary.dirs if set, otherwise fallback to
    // hadoop.tmp.dir
    String tempPaths =
        mappedProperties.remove(
            GoogleHadoopFileSystemConfiguration.GCS_WRITE_TEMPORARY_FILES_PATH.getKey());
    if (tempPaths == null || tempPaths.isEmpty()) {
      tempPaths = config.get("hadoop.tmp.dir");
    }
    if (tempPaths != null && !tempPaths.isEmpty()) {
      mappedProperties.put(prefix + TEMPORARY_PATHS_KEY, tempPaths);
    }

    // User agent is computed from GHFS_ID and an optional suffix, not a simple 1:1 mapping.
    mappedProperties.put(
        prefix + USER_AGENT_KEY, GoogleHadoopFileSystemConfiguration.getApplicationName(config));

    Optional<Protocol> protocol = mapTransportProtocol(config, mappedProperties, prefix);
    populateReadDefaults(mappedProperties, prefix, protocol);
    mapRetryConfigs(config, mappedProperties, prefix, protocol);

    mapEncryptionKey(config, mappedProperties, prefix);

    removeSweptAuthKeys(mappedProperties, prefix);
    mapProxyConfigs(config, prefix, mappedProperties);
    mapHttpTimeouts(config, prefix, mappedProperties);
    mapAuthIdentityConfigs(config, prefix, mappedProperties);

    return mappedProperties;
  }

  /**
   * Maps {@code fs.gs.client.type} / {@code fs.gs.bidi.enable} to Analytics Core's {@code
   * client.protocol} and returns the resolved {@link Protocol} (if recognized). Appendable writes
   * are enabled for {@link Protocol#BIDI} unless {@code channel.write.bidi.enabled} is set
   * explicitly.
   */
  private static Optional<Protocol> mapTransportProtocol(
      Configuration config, Map<String, String> map, String prefix) {
    boolean transportConfigured =
        config.get(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey()) != null
            || config.get(
                    GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey())
                != null;

    // Connector transport keys are not valid Analytics Core properties.
    map.remove(GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.getKey());
    map.remove(GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.getKey());

    String protocolKey = prefix + CLIENT_PROTOCOL_KEY;
    Optional<Protocol> resolvedProtocol;
    if (transportConfigured || !map.containsKey(protocolKey)) {
      Protocol protocol = toProtocol(config);
      map.put(protocolKey, protocol.name());
      resolvedProtocol = Optional.of(protocol);
    } else {
      resolvedProtocol = parseProtocol(map.get(protocolKey));
    }

    String bidiWriteKey = prefix + BIDI_WRITE_ENABLED_KEY;
    // Explicit channel.write.bidi.enabled wins (opt-out for non-zonal buckets).
    if (!map.containsKey(bidiWriteKey)) {
      boolean isBidi = resolvedProtocol.isPresent() && resolvedProtocol.get() == Protocol.BIDI;
      map.put(bidiWriteKey, String.valueOf(isBidi));
    }
    if (!Boolean.parseBoolean(map.get(bidiWriteKey))) {
      // Only meaningful for appendable writes.
      map.remove(prefix + BIDI_WRITE_FINALIZE_ON_CLOSE_KEY);
    }
    return resolvedProtocol;
  }

  /**
   * Applies connector read defaults without overriding explicit user settings (neither mapped
   * {@code fs.gs.*} keys nor direct Analytics Core keys).
   */
  private static void populateReadDefaults(
      Map<String, String> map, String prefix, Optional<Protocol> protocol) {
    putDefaultIfBlank(
        map,
        prefix + READ_THREAD_COUNT_KEY,
        String.valueOf(
            GoogleHadoopFileSystemConfiguration.defaultVectoredReadThreadCount(
                Runtime.getRuntime().availableProcessors())));
    putDefaultIfBlank(
        map,
        prefix + SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY,
        String.valueOf(DEFAULT_SMALL_FILE_FOOTER_PREFETCH_SIZE_BYTES));
    putDefaultIfBlank(
        map, prefix + READ_CHUNK_SIZE_KEY, String.valueOf(DEFAULT_READ_CHUNK_SIZE_BYTES));
    if (protocol.isPresent()
        && (protocol.get() == Protocol.GRPC || protocol.get() == Protocol.BIDI)) {
      putDefaultIfBlank(
          map,
          prefix + RANDOM_READ_MIN_REQ_SIZE_KEY,
          String.valueOf(DEFAULT_RANDOM_READ_MIN_REQUEST_SIZE_BYTES));
    }
  }

  /**
   * Maps an explicitly set {@code fs.gs.http.max.retry} onto {@code analytics-core.retry.*} when
   * the resolved protocol is {@link Protocol#HTTP}. When the key is not set, nothing is added and
   * the {@code java-storage} default {@code RetrySettings} apply.
   *
   * <p>The retry count is mapped as {@code max-attempts = retries + 1} and overrides a
   * passed-through {@code analytics-core.retry.max-attempts}. When {@code retries > 0}, the total
   * timeout is raised to the Apiary client's 30 minutes ({@link #APIARY_MAX_RETRY_ELAPSED_TIME_MS})
   * unless {@code analytics-core.retry.total-timeout-ms} is passed through: under the {@code
   * java-storage} default of 50 seconds the timeout ends the retries after about five requests, so
   * a higher attempt count alone would have no effect. When {@code retries == 0} (single attempt,
   * fail-fast), {@code total-timeout-ms} is left unset so deadlines are not widened. The backoff
   * delays stay at the {@code java-storage} defaults.
   *
   * <p>For {@link Protocol#GRPC} and {@link Protocol#BIDI} the key is ignored, as the legacy {@code
   * STORAGE_CLIENT} ignores it. The connector's {@code fs.gs.http.max.retry} key is removed from
   * the map for all protocols.
   */
  private static void mapRetryConfigs(
      Configuration config, Map<String, String> map, String prefix, Optional<Protocol> protocol) {
    String maxRetryHadoopKey = GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.getKey();
    map.remove(maxRetryHadoopKey);

    if (!protocol.isPresent() || protocol.get() != Protocol.HTTP) {
      return;
    }
    if (config.get(maxRetryHadoopKey) == null) {
      return;
    }

    long maxRetries = parseMaxHttpRetries(config);
    map.put(prefix + RETRY_MAX_ATTEMPTS_KEY, String.valueOf(maxRetries + 1L));
    if (maxRetries > 0) {
      putDefaultIfBlank(
          map,
          prefix + RETRY_TOTAL_TIMEOUT_MS_KEY,
          String.valueOf(APIARY_MAX_RETRY_ELAPSED_TIME_MS));
    }
  }

  private static int parseMaxHttpRetries(Configuration config) {
    String key = GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.getKey();
    int maxRetries;
    try {
      maxRetries =
          GoogleHadoopFileSystemConfiguration.GCS_HTTP_MAX_RETRY.get(config, config::getInt);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid integer value '%s' for key %s (expected non-negative integer)",
              config.get(key), key),
          e);
    }
    checkArgument(
        maxRetries >= 0, "Invalid value %s for key %s: must be non-negative", maxRetries, key);
    return maxRetries;
  }

  /**
   * Maps directory, HNS, and batch connector settings only when {@code
   * fs.gs.analytics.core.directory.operations.enable} is {@code true}. When disabled, removes swept
   * batch keys ({@code fs.gs.batch.threads}, {@code fs.gs.max.requests.per.batch}) and
   * connector-spelled directory keys so upgrading Analytics Core cannot break read/write-only
   * clusters with legacy batch or regex values.
   */
  private static void mapDirectoryOperationConfigs(
      Configuration config, Map<String, String> map, String prefix) {
    map.remove(
        GoogleHadoopFileSystemConfiguration.GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE
            .getKey());
    boolean directoryOpsEnabled =
        GoogleHadoopFileSystemConfiguration.GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.get(
            config, config::getBoolean);
    if (!directoryOpsEnabled) {
      DIRECTORY_OPERATION_KEY_MAPPINGS.keySet().forEach(map::remove);
      map.remove(GoogleHadoopFileSystemConfiguration.GCS_BATCH_THREADS.getKey());
      map.remove(prefix + BATCH_THREADS_KEY);
      map.remove(GoogleHadoopFileSystemConfiguration.GCS_MAX_REQUESTS_PER_BATCH.getKey());
      map.remove(prefix + MAX_REQUESTS_PER_BATCH_KEY);
      return;
    }

    DIRECTORY_OPERATION_KEY_MAPPINGS.forEach(
        (hadoopKey, analyticsKey) -> mapAndRemoveSource(hadoopKey, map, prefix + analyticsKey));
    mapBatchConfigs(config, map, prefix);
  }

  private static void mapBatchConfigs(
      Configuration config, Map<String, String> map, String prefix) {
    String batchThreadsKey = GoogleHadoopFileSystemConfiguration.GCS_BATCH_THREADS.getKey();
    map.remove(batchThreadsKey);
    map.remove(prefix + BATCH_THREADS_KEY);
    if (config.get(batchThreadsKey) != null) {
      int batchThreads =
          parseBatchInt(config, GoogleHadoopFileSystemConfiguration.GCS_BATCH_THREADS);
      checkArgument(
          batchThreads >= 0,
          "Invalid value %s for key %s: must be non-negative",
          batchThreads,
          batchThreadsKey);
      if (batchThreads > MAX_ANALYTICS_CORE_BATCH_THREADS) {
        logger.atWarning().log(
            "%s=%d exceeds Analytics Core maximum %d; clamping to %d",
            batchThreadsKey,
            batchThreads,
            MAX_ANALYTICS_CORE_BATCH_THREADS,
            MAX_ANALYTICS_CORE_BATCH_THREADS);
        batchThreads = MAX_ANALYTICS_CORE_BATCH_THREADS;
      }
      map.put(prefix + BATCH_THREADS_KEY, String.valueOf(batchThreads));
    }

    String maxRequestsKey = GoogleHadoopFileSystemConfiguration.GCS_MAX_REQUESTS_PER_BATCH.getKey();
    map.remove(maxRequestsKey);
    map.remove(prefix + MAX_REQUESTS_PER_BATCH_KEY);
    if (config.get(maxRequestsKey) != null) {
      int maxRequestsPerBatch =
          parseBatchInt(config, GoogleHadoopFileSystemConfiguration.GCS_MAX_REQUESTS_PER_BATCH);
      checkArgument(
          maxRequestsPerBatch >= 1,
          "Invalid value %s for key %s: must be positive",
          maxRequestsPerBatch,
          maxRequestsKey);
      map.put(prefix + MAX_REQUESTS_PER_BATCH_KEY, String.valueOf(maxRequestsPerBatch));
    }
  }

  private static int parseBatchInt(
      Configuration config, HadoopConfigurationProperty<Integer> property) {
    String key = property.getKey();
    try {
      return property.get(config, config::getInt);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format("Invalid integer value '%s' for key %s", config.get(key), key), e);
    }
  }

  private static void putDefaultIfBlank(Map<String, String> map, String key, String defaultValue) {
    String existing = map.get(key);
    if (existing == null || existing.trim().isEmpty()) {
      map.put(key, defaultValue);
    }
  }

  /** Resolves the Analytics Core {@link Protocol} for the connector's transport configuration. */
  @VisibleForTesting
  static Protocol toProtocol(Configuration config) {
    ClientType clientType =
        GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE.get(config, config::getEnum);
    if (clientType != ClientType.STORAGE_CLIENT) {
      return Protocol.HTTP;
    }
    boolean bidiEnabled =
        GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE.get(
            config, config::getBoolean);
    return bidiEnabled ? Protocol.BIDI : Protocol.GRPC;
  }

  /** Parses a pass-through {@code client.protocol}; unknown values are left to Analytics Core. */
  private static Optional<Protocol> parseProtocol(String value) {
    if (isNullOrEmpty(value)) {
      return Optional.empty();
    }
    try {
      return Optional.of(Protocol.valueOf(value.trim().toUpperCase(Locale.ROOT)));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /**
   * Returns whether a Hadoop token plugin ({@code ACCESS_TOKEN_PROVIDER} or a delegation token
   * binding) supplies the identity, in which case the connector builds the credentials itself.
   */
  static boolean usesHadoopTokenProvider(Configuration config) {
    return AUTHENTICATION_TYPE.get(config, config::getEnum)
            == AuthenticationType.ACCESS_TOKEN_PROVIDER
        || !isNullOrEmpty(DELEGATION_TOKEN_BINDING_CLASS.get(config, config::get));
  }

  /**
   * Maps {@code fs.gs.encryption.key} via {@code getPassword} so JCEKS secrets are resolved for
   * both CSEK reads and writes.
   */
  private static void mapEncryptionKey(
      Configuration config, Map<String, String> map, String prefix) {
    map.remove(GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getKey());
    RedactedString encryptionKey =
        GoogleHadoopFileSystemConfiguration.GCS_ENCRYPTION_KEY.getPassword(config);
    if (encryptionKey != null) {
      map.put(prefix + ENCRYPTION_KEY_KEY, encryptionKey.value());
      map.put(prefix + DECRYPTION_KEY_KEY, encryptionKey.value());
    }
  }

  private static void mapProxyConfigs(
      Configuration config, String prefix, Map<String, String> map) {
    URI parsedProxy =
        HttpTransportFactory.parseProxyAddress(PROXY_ADDRESS.get(config, config::get));
    if (parsedProxy != null) {
      map.put(
          prefix + PROXY_ADDRESS_KEY,
          (parsedProxy.getScheme() == null ? "" : "http://") + parsedProxy.getRawAuthority());
    }
    mapSecretProperty(config, map, PROXY_USERNAME, prefix + PROXY_USERNAME_KEY);
    mapSecretProperty(config, map, PROXY_PASSWORD, prefix + PROXY_PASSWORD_KEY);
  }

  /**
   * Maps the HTTP timeouts in milliseconds. {@code 0} means no timeout in both the connector and
   * Analytics Core.
   */
  private static void mapHttpTimeouts(
      Configuration config, String prefix, Map<String, String> map) {
    map.put(
        prefix + HTTP_CONNECT_TIMEOUT_KEY,
        Long.toString(
            GoogleHadoopFileSystemConfiguration.GCS_HTTP_CONNECT_TIMEOUT
                .getTimeDuration(config)
                .toMillis()));
    map.put(
        prefix + HTTP_READ_TIMEOUT_KEY,
        Long.toString(HTTP_READ_TIMEOUT.getTimeDuration(config).toMillis()));
  }

  /**
   * Maps the auth type and only the keys that type uses, so secrets of other auth types left in a
   * shared cluster config are not forwarded. {@code ACCESS_TOKEN_PROVIDER} and delegation tokens
   * are Hadoop-only plugins and map to nothing; the connector keeps building those credentials
   * itself.
   */
  private static void mapAuthIdentityConfigs(
      Configuration config, String prefix, Map<String, String> map) {
    if (usesHadoopTokenProvider(config)) {
      return;
    }
    AuthenticationType authType = AUTHENTICATION_TYPE.get(config, config::getEnum);
    map.put(prefix + AUTH_TYPE_KEY, toAnalyticsCoreAuthType(authType));

    switch (authType) {
      case SERVICE_ACCOUNT_JSON_KEYFILE:
        mapStringProperty(
            config, map, SERVICE_ACCOUNT_JSON_KEYFILE, prefix + SERVICE_ACCOUNT_JSON_KEYFILE_KEY);
        break;
      case WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE:
        mapStringProperty(
            config,
            map,
            WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE,
            prefix + WORKLOAD_IDENTITY_CREDENTIAL_CONFIG_FILE_KEY);
        break;
      case USER_CREDENTIALS:
        mapStringProperty(config, map, AUTH_CLIENT_ID, prefix + CLIENT_ID_KEY);
        mapSecretProperty(config, map, AUTH_CLIENT_SECRET, prefix + CLIENT_SECRET_KEY);
        mapSecretProperty(config, map, AUTH_REFRESH_TOKEN, prefix + REFRESH_TOKEN_KEY);
        break;
      default:
        break;
    }

    mapImpersonationServiceAccount(config, prefix, map);
    if (TOKEN_SERVER_URL_AUTH_TYPES.contains(authType)) {
      mapStringProperty(config, map, TOKEN_SERVER_URL, prefix + TOKEN_SERVER_URI_KEY);
    }
  }

  private static void mapImpersonationServiceAccount(
      Configuration config, String prefix, Map<String, String> map) {
    try {
      Optional<String> impersonationServiceAccount =
          HadoopCredentialsConfiguration.getImpersonationServiceAccount(config, GCS_CONFIG_PREFIX);
      impersonationServiceAccount.ifPresent(
          account -> {
            checkArgument(
                !account.trim().isEmpty(), "Impersonation service account must not be blank");
            map.put(prefix + IMPERSONATION_SERVICE_ACCOUNT_KEY, account);
          });
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to resolve impersonation service account", e);
    }
  }

  /**
   * Removes the auth and proxy keys swept in from the Hadoop configuration, in both the connector
   * and the Analytics Core spelling, so that only the keys mapped from connector config remain.
   */
  private static void removeSweptAuthKeys(Map<String, String> map, String prefix) {
    String connectorAuthPrefix = prefix + "auth.";
    String connectorProxyPrefix = prefix + "proxy.";
    String connectorTokenServerUrlKey = prefix + "token.server.url";
    String analyticsCoreAuthPrefix = prefix + "analytics-core.auth.";
    map.keySet()
        .removeIf(
            key ->
                key.startsWith(connectorAuthPrefix)
                    || key.startsWith(connectorProxyPrefix)
                    || key.equals(connectorTokenServerUrlKey)
                    || key.startsWith(analyticsCoreAuthPrefix));
  }

  private static String toAnalyticsCoreAuthType(AuthenticationType authType) {
    if (authType == AuthenticationType.WORKLOAD_IDENTITY_FEDERATION_CREDENTIAL_CONFIG_FILE) {
      return WORKLOAD_IDENTITY_FEDERATION_VALUE;
    }
    return authType.name();
  }

  /** Maps a plain property when it is set to a non-empty value, as the connector treats it. */
  private static void mapStringProperty(
      Configuration config,
      Map<String, String> map,
      HadoopConfigurationProperty<String> property,
      String analyticsCoreKey) {
    String value = property.get(config, config::get);
    if (value != null && !value.isEmpty()) {
      map.put(analyticsCoreKey, value);
    }
  }

  /** Maps a secret via {@code getPassword}, so values held in a JCEKS provider are resolved. */
  private static void mapSecretProperty(
      Configuration config,
      Map<String, String> map,
      HadoopConfigurationProperty<RedactedString> property,
      String analyticsCoreKey) {
    RedactedString secret = property.getPassword(config);
    if (secret != null) {
      map.put(analyticsCoreKey, secret.value());
    }
  }

  private static void mapAndRemoveSource(
      String hadoopKey, Map<String, String> map, String analyticsCoreKey) {
    String value = map.remove(hadoopKey);
    if (value != null) {
      if (BYTE_SIZE_KEYS.contains(hadoopKey)) {
        value = toBytes(hadoopKey, value);
      } else if (hadoopKey.equals(
          GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_FADVISE.getKey())) {
        value = toFileAccessPattern(value);
      } else if (hadoopKey.equals(
          GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getKey())) {
        value = toUploadType(value);
      } else if (hadoopKey.equals(
          GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE.getKey())) {
        value = toPartFileCleanupType(value);
      }
      map.put(analyticsCoreKey, value);
    }
  }

  /**
   * Converts a byte-size value that may carry a binary prefix (e.g. {@code 8m}, as set by Hadoop
   * 3.5's {@code core-default.xml}) to a plain byte count, the same way the connector reads these
   * keys via {@link Configuration#getLongBytes}. Analytics Core parses these values with {@link
   * Integer#parseInt} and does not understand binary prefixes.
   *
   * <p>Malformed values throw {@link IllegalArgumentException} naming the key, for parity with
   * {@code Configuration#getLongBytes}, which also fails on malformed input. Unlike the enum
   * helpers below, this intentionally does <em>not</em> fall back to a default: a silently
   * defaulted buffer or chunk size is an invisible performance cliff.
   */
  private static String toBytes(String hadoopKey, String value) {
    try {
      return String.valueOf(TraditionalBinaryPrefix.string2long(value.trim()));
    } catch (RuntimeException e) {
      // string2long surfaces IllegalArgumentException, NumberFormatException or
      // StringIndexOutOfBoundsException (empty value); none of them name the key.
      throw new IllegalArgumentException(
          String.format(
              "Invalid byte-size value '%s' for key %s (expected e.g. 8388608 or 8m)",
              value, hadoopKey),
          e);
    }
  }

  private static String toUploadType(String uploadType) {
    String normalized = uploadType.replace('-', '_').toUpperCase();
    switch (normalized) {
      case "CHUNK_UPLOAD":
      case "WRITE_TO_DISK_THEN_UPLOAD":
      case "JOURNALING":
      case "PARALLEL_COMPOSITE_UPLOAD":
        return normalized;
      default:
        return GoogleHadoopFileSystemConfiguration.GCS_CLIENT_UPLOAD_TYPE.getDefault().name();
    }
  }

  private static String toPartFileCleanupType(String cleanupType) {
    String normalized = cleanupType.replace('-', '_').toUpperCase();
    switch (normalized) {
      case "ALWAYS":
      case "NEVER":
      case "ON_SUCCESS":
        return normalized;
      default:
        return GoogleHadoopFileSystemConfiguration.GCS_PCU_PART_FILE_CLEANUP_TYPE
            .getDefault()
            .name();
    }
  }

  private static String toFileAccessPattern(String fadvise) {
    switch (fadvise.toUpperCase()) {
      case "AUTO":
        return "AUTO_SEQUENTIAL";
      case "AUTO_RANDOM":
        return "AUTO_RANDOM";
      case "SEQUENTIAL":
        return "SEQUENTIAL";
      case "RANDOM":
        return "RANDOM";
      default:
        return "AUTO_SEQUENTIAL";
    }
  }
}
