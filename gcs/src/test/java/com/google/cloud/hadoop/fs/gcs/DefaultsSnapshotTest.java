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

import com.google.cloud.hadoop.gcsio.CreateFileOptions;
import com.google.cloud.hadoop.gcsio.CreateFileOptions.WriteMode;
import com.google.cloud.hadoop.gcsio.CreateObjectOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions.MetricsSink;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions.Fadvise;
import com.google.cloud.hadoop.gcsio.ListObjectOptions;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions.PartFileCleanupType;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions.PipeType;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions.UploadType;
import com.google.cloud.hadoop.util.RequesterPaysOptions.RequesterPaysMode;
import com.google.cloud.hadoop.util.RetryHttpInitializerOptions;
import java.time.Duration;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Snapshot test pinning effective default runtime options across GHFS, GCSIO, and Analytics Core
 * config mapping to catch silent default drift during automated or manual refactors.
 *
 * <p>Environment-derived values (CPU-scaled vectored read threads, connector version strings, and
 * {@code GOOGLE_CLOUD_UNIVERSE_DOMAIN}) are intentionally excluded or bounded to remain hermetic
 * across hosts.
 */
@RunWith(JUnit4.class)
public final class DefaultsSnapshotTest {

  private static final int EXPECTED_DEFAULT_UPLOAD_CHUNK_SIZE =
      Runtime.getRuntime().maxMemory() < 512L * 1024 * 1024 ? 8 * 1024 * 1024 : 24 * 1024 * 1024;

  @Test
  public void resolvedGcsFsOptions_matchesExpectedDefaults() {
    GoogleCloudStorageFileSystemOptions fsOptions =
        GoogleHadoopFileSystemConfiguration.getGcsFsOptionsBuilder(new Configuration(false))
            .build();

    assertThat(fsOptions.getClientType()).isEqualTo(ClientType.HTTP_API_CLIENT);
    assertThat(fsOptions.isBucketDeleteEnabled()).isFalse();
    assertThat(fsOptions.isPerformanceCacheEnabled()).isFalse();
    assertThat(fsOptions.getPerformanceCacheOptions().getMaxEntryAge())
        .isEqualTo(Duration.ofSeconds(5));
    assertThat(fsOptions.isStatusParallelEnabled()).isTrue();
    assertThat(fsOptions.isEnsureNoConflictingItems()).isTrue();
    assertThat(fsOptions.isSkipConflictCheckForStagingPathsEnabled()).isFalse();
    assertThat(fsOptions.isCloudLoggingEnabled()).isFalse();
    assertThat(fsOptions.isAnalyticsCoreEnabled()).isFalse();
    assertThat(fsOptions.isAnalyticsCoreWriteEnabled()).isFalse();
    assertThat(fsOptions.isAnalyticsCoreDirectoryOperationsEnabled()).isFalse();
    assertThat(fsOptions.getMarkerFilePattern()).isNull();

    GoogleCloudStorageOptions gcs = fsOptions.getCloudStorageOptions();
    assertThat(gcs.getStorageRootUrl()).isEqualTo("https://storage.googleapis.com/");
    assertThat(gcs.getStorageServicePath()).isEqualTo("storage/v1/");
    assertThat(gcs.getProjectId()).isNull();
    assertThat(gcs.isAutoRepairImplicitDirectoriesEnabled()).isTrue();
    assertThat(gcs.getMaxWaitTimeForEmptyObjectCreation()).isEqualTo(Duration.ofSeconds(3));
    assertThat(gcs.getMaxListItemsPerCall()).isEqualTo(5_000);
    assertThat(gcs.getMaxRequestsPerBatch()).isEqualTo(15);
    assertThat(gcs.getBatchThreads()).isEqualTo(15);
    assertThat(gcs.getMaxHttpRequestRetries()).isEqualTo(10);
    assertThat(gcs.getHttpRequestConnectTimeout()).isEqualTo(Duration.ofSeconds(5));
    assertThat(gcs.getHttpRequestReadTimeout()).isEqualTo(Duration.ofSeconds(5));
    assertThat(gcs.getHttpRequestHeaders()).isEmpty();
    assertThat(gcs.isCopyWithRewriteEnabled()).isTrue();
    assertThat(gcs.getMaxRewriteChunkSize()).isEqualTo(512L * 1024 * 1024);
    assertThat(gcs.isMoveOperationEnabled()).isTrue();
    assertThat(gcs.isHnBucketRenameEnabled()).isTrue();
    assertThat(gcs.isHnOptimizationEnabled()).isFalse();
    assertThat(gcs.isComposeDeleteSourceEnabled()).isFalse();
    assertThat(gcs.isGrpcEnabled()).isFalse();
    assertThat(gcs.isGrpcWriteEnabled()).isFalse();
    assertThat(gcs.isDirectPathPreferred()).isTrue();
    assertThat(gcs.isTrafficDirectorEnabled()).isTrue();
    assertThat(gcs.getGrpcMessageTimeoutCheckInterval()).isEqualTo(Duration.ofSeconds(1));
    assertThat(gcs.isBidiEnabled()).isFalse();
    assertThat(gcs.isFinalizeBeforeClose()).isFalse();
    assertThat(gcs.isStorageClientCachingEnabled()).isFalse();
    assertThat(gcs.getMetricsSink()).isEqualTo(MetricsSink.NONE);
    assertThat(gcs.isTraceLogEnabled()).isFalse();
    assertThat(gcs.isOperationTraceLogEnabled()).isFalse();
    assertThat(gcs.getRequesterPaysOptions().getMode()).isEqualTo(RequesterPaysMode.DISABLED);
    // Pins current HadoopConfigurationProperty.getStringCollection behavior, which splits an empty
    // default string via Splitter.on(',') without omitEmptyStrings(), yielding [""].
    // TODO: Update to isEmpty() if HadoopConfigurationProperty.getStringCollection is fixed.
    assertThat(gcs.getRequesterPaysOptions().getBuckets()).containsExactly("");
  }

  @Test
  public void resolvedReadAndWriteChannelOptions_matchesExpectedDefaults() {
    Configuration empty = new Configuration(false);

    GoogleCloudStorageReadOptions read =
        GoogleHadoopFileSystemConfiguration.getReadChannelOptions(empty);
    assertThat(read.getFadvise()).isEqualTo(Fadvise.AUTO);
    assertThat(read.isFastFailOnNotFoundEnabled()).isTrue();
    assertThat(read.isGzipEncodingSupportEnabled()).isFalse();
    assertThat(read.getInplaceSeekLimit()).isEqualTo(8L * 1024 * 1024);
    assertThat(read.getMinRangeRequestSize()).isEqualTo(2L * 1024 * 1024);
    assertThat(read.getBlockSize()).isEqualTo(64L * 1024 * 1024);
    assertThat(read.getFadviseRequestTrackCount()).isEqualTo(3);
    assertThat(read.isReadExactRequestedBytesEnabled()).isFalse();
    assertThat(read.isGrpcChecksumsEnabled()).isFalse();
    assertThat(read.isGrpcReadZeroCopyEnabled()).isTrue();
    assertThat(read.getGrpcReadMessageTimeout()).isEqualTo(Duration.ofSeconds(3));
    assertThat(read.getGrpcReadTimeout()).isEqualTo(Duration.ofHours(1));
    assertThat(read.getBidiThreadCount()).isEqualTo(16);
    assertThat(read.getBidiClientTimeout()).isEqualTo(30);
    assertThat(read.getBidiCacheMaxSize()).isEqualTo(100);
    assertThat(read.getBidiCacheExpireSec()).isEqualTo(600);
    assertThat(read.getLatencyLoggingThreshold()).isEqualTo(10_000L);
    assertThat(read.getBackoffInitialInterval()).isEqualTo(Duration.ofMillis(200));
    assertThat(read.getBackoffMaxInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(read.getBackoffMaxElapsedTime()).isEqualTo(Duration.ofMinutes(2));
    assertThat(read.getBackoffMultiplier()).isEqualTo(1.5);
    assertThat(read.getBackoffRandomizationFactor()).isEqualTo(0.5);

    AsyncWriteChannelOptions write =
        GoogleHadoopFileSystemConfiguration.getWriteChannelOptions(empty);
    assertThat(write.getBufferSize()).isEqualTo(8 * 1024 * 1024);
    assertThat(write.getPipeBufferSize()).isEqualTo(1024 * 1024);
    assertThat(write.getPipeType()).isEqualTo(PipeType.IO_STREAM_PIPE);
    assertThat(write.getUploadChunkSize()).isEqualTo(EXPECTED_DEFAULT_UPLOAD_CHUNK_SIZE);
    assertThat(write.getUploadCacheSize()).isEqualTo(0);
    assertThat(write.isDirectUploadEnabled()).isFalse();
    assertThat(write.isRollingChecksumEnabled()).isTrue();
    assertThat(write.isGrpcChecksumsEnabled()).isFalse();
    assertThat(write.getNumberOfBufferedRequests()).isEqualTo(20);
    assertThat(write.getGrpcWriteMessageTimeout()).isEqualTo(Duration.ofSeconds(3));
    assertThat(write.getGrpcWriteTimeout()).isEqualTo(Duration.ofMinutes(10));
    assertThat(write.getUploadType()).isEqualTo(UploadType.CHUNK_UPLOAD);
    // Pins current HadoopConfigurationProperty.getStringCollection behavior (Splitter.on(',')
    // without omitEmptyStrings() on an empty default string yields [""]).
    // TODO: Update to isEmpty() if HadoopConfigurationProperty.getStringCollection is fixed.
    assertThat(write.getTemporaryPaths()).containsExactly("");
    assertThat(write.getPCUBufferCount()).isEqualTo(1);
    assertThat(write.getPCUBufferCapacity()).isEqualTo(32 * 1024 * 1024);
    assertThat(write.getPartFileCleanupType()).isEqualTo(PartFileCleanupType.ALWAYS);
    assertThat(write.getPartFileNamePrefix()).isEmpty();
  }

  @Test
  public void gcsioAndUtilBuilderDefaults_matchesExpectedDefaults() {
    assertThat(CreateObjectOptions.DEFAULT_NO_OVERWRITE.isOverwriteExisting()).isFalse();
    assertThat(CreateObjectOptions.DEFAULT_OVERWRITE.isOverwriteExisting()).isTrue();
    assertThat(CreateObjectOptions.DEFAULT_NO_OVERWRITE.getContentType())
        .isEqualTo("application/octet-stream");
    assertThat(CreateObjectOptions.DEFAULT_NO_OVERWRITE.isEnsureEmptyObjectsMetadataMatch())
        .isTrue();
    assertThat(CreateObjectOptions.DEFAULT_NO_OVERWRITE.isDeleteSourceObjects()).isFalse();

    assertThat(CreateFileOptions.DEFAULT.getWriteMode()).isEqualTo(WriteMode.CREATE_NEW);
    assertThat(CreateFileOptions.DEFAULT.isEnsureNoDirectoryConflict()).isTrue();
    assertThat(CreateFileOptions.DEFAULT.getMinSyncInterval()).isEqualTo(Duration.ZERO);
    assertThat(CreateFileOptions.DEFAULT.getOverwriteGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);

    assertThat(ListObjectOptions.DEFAULT.getDelimiter())
        .isEqualTo(GoogleCloudStorage.PATH_DELIMITER);
    assertThat(ListObjectOptions.DEFAULT.isIncludePrefix()).isFalse();
    assertThat(ListObjectOptions.DEFAULT.isIncludeFoldersAsPrefixes()).isFalse();
    assertThat(ListObjectOptions.DEFAULT.getMaxResults())
        .isEqualTo(GoogleCloudStorage.MAX_RESULTS_UNLIMITED);
    assertThat(ListObjectOptions.DEFAULT_FLAT_LIST.getDelimiter()).isNull();

    assertThat(RetryHttpInitializerOptions.DEFAULT.getConnectTimeout())
        .isEqualTo(Duration.ofSeconds(5));
    assertThat(RetryHttpInitializerOptions.DEFAULT.getReadTimeout())
        .isEqualTo(Duration.ofSeconds(5));
    assertThat(RetryHttpInitializerOptions.DEFAULT.getMaxRequestRetries()).isEqualTo(10);
  }

  @Test
  public void analyticsCoreConfigMapper_emptyConfig_mapsExpectedStableDefaults() {
    Map<String, String> mapped =
        AnalyticsCoreConfigMapper.mapConfigs(new Configuration(false), "fs.gs.");

    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.HTTP_CONNECT_TIMEOUT_KEY))
        .isEqualTo("5000");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.HTTP_READ_TIMEOUT_KEY))
        .isEqualTo("5000");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.CLIENT_PROTOCOL_KEY))
        .isEqualTo("HTTP");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY))
        .isEqualTo("false");
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.RETRY_MAX_ATTEMPTS_KEY);
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.RETRY_TOTAL_TIMEOUT_MS_KEY);
    assertThat(
            Integer.parseInt(
                mapped.get("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY)))
        .isAtLeast(16);
    assertThat(
            Integer.parseInt(
                mapped.get("fs.gs." + AnalyticsCoreConfigMapper.READ_THREAD_COUNT_KEY)))
        .isAtMost(128);
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY))
        .isEqualTo("262144");
    assertThat(mapped.get("fs.gs." + AnalyticsCoreConfigMapper.READ_CHUNK_SIZE_KEY)).isEqualTo("0");
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.RANDOM_READ_MIN_REQ_SIZE_KEY);
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.FOOTER_CACHE_ENABLED_KEY);
    assertThat(mapped)
        .doesNotContainKey("fs.gs." + AnalyticsCoreConfigMapper.INPLACE_SEEK_LIMIT_KEY);
  }
}
