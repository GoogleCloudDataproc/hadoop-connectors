/*
 * Copyright 2026 Google Inc.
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

import static com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage.getInMemoryGoogleCloudStorageOptions;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.client.googleapis.json.GoogleJsonError;
import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.HttpStatusCodes;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.core.GoogleCloudStorageInputStream;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage;
import com.google.cloud.hadoop.util.ApiErrorExtractor;
import com.google.cloud.hadoop.util.ITraceFactory;
import com.google.cloud.hadoop.util.ITraceOperation;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessDeniedException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntFunction;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.statistics.DurationTracker;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class GoogleHadoopFSInputStreamTest {

  // TODO(user): Add test cases for when isAnalyticsCoreEnabled is false in a follow-up PR.

  private AutoCloseable mocks;

  @Mock private GoogleHadoopFileSystem mockGhfs;
  @Mock private GoogleCloudStorageFileSystem mockGcsFs;
  @Mock private GcsFileSystem mockAnalyticsGcsFs;
  @Mock private GoogleCloudStorageInputStream mockAnalyticsInputStream;
  @Mock private GhfsInstrumentation mockInstrumentation;
  @Mock private GhfsInputStreamStatistics mockInputStreamStatistics;
  @Mock private GoogleCloudStorageFileSystemOptions mockOptions;
  @Mock private GoogleCloudStorageOptions mockCloudStorageOptions;
  @Mock private GoogleCloudStorageReadOptions mockReadChannelOptions;
  @Mock private DurationTracker mockDurationTracker;
  @Mock private ITraceFactory mockTraceFactory;
  @Mock private ITraceOperation mockTraceOperation;

  private URI gcsPath;
  private FileInfo fileInfo;
  private FileSystem.Statistics statistics;
  private final GhfsGlobalStorageStatistics globalStorageStatistics =
      new GhfsGlobalStorageStatistics();

  @Before
  public void setUp() {
    gcsPath = URI.create("gs://test-bucket/test-file");
    fileInfo =
        FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId("test-bucket", "test-file", /* generationId= */ 1L),
                /* creationTime= */ 0L,
                /* modificationTime= */ 0L,
                /* size= */ 1000L,
                /* contentType= */ null,
                /* contentEncoding= */ null,
                /* metadata= */ null,
                /* contentGeneration= */ 1L,
                /* metaGeneration= */ 1L,
                /* verificationAttributes= */ null));

    mocks = MockitoAnnotations.openMocks(this);

    // Real instance because FileSystem.Statistics is final
    statistics = FileSystem.getStatistics("gs", GoogleHadoopFileSystem.class);

    // Stubbing the GCS FS and Instrumentation
    when(mockGhfs.getGcsFs()).thenReturn(mockGcsFs);
    when(mockGhfs.getInstrumentation()).thenReturn(mockInstrumentation);
    when(mockInstrumentation.newInputStreamStatistics(statistics))
        .thenReturn(mockInputStreamStatistics);
    when(mockGhfs.getGlobalGcsStorageStatistics()).thenReturn(globalStorageStatistics);
    when(mockGhfs.getTraceFactory()).thenReturn(mockTraceFactory);
    when(mockTraceFactory.createRootWithLogging(any(), any())).thenReturn(mockTraceOperation);

    // Stubbing the options chain to avoid NullPointerException
    when(mockGcsFs.getOptions()).thenReturn(mockOptions);
    when(mockOptions.getCloudStorageOptions()).thenReturn(mockCloudStorageOptions);
    when(mockCloudStorageOptions.getReadChannelOptions()).thenReturn(mockReadChannelOptions);
    // fast-fail on not found is enabled by default
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(true);
    when(mockInputStreamStatistics.trackDuration(any(String.class), anyLong()))
        .thenReturn(mockDurationTracker);
    try {
      when(mockInputStreamStatistics.trackDuration(any(String.class)))
          .thenReturn(mockDurationTracker);
    } catch (Exception e) {
      // If method doesn't exist, ignore
    }
  }

  @After
  public void tearDown() throws Exception {
    if (mocks != null) {
      mocks.close();
    }
  }

  @Test
  public void create_withAnalyticsCoreEnabled_returnsInputStreamWithAnalyticsChannel()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);

    // Instance mocking instead of static mocking
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThat(inputStream).isNotNull();
  }

  @Test
  public void readVectored_withAnalyticsCoreEnabled_delegatesToAnalyticsChannel()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    FileRange range = mock(FileRange.class);
    when(range.getOffset()).thenReturn(0L);
    when(range.getLength()).thenReturn(100);
    // Ensure non-null CompletableFuture to avoid NPE in range metadata construction
    lenient().when(range.getData()).thenReturn(new java.util.concurrent.CompletableFuture<>());
    List<FileRange> ranges = Arrays.asList(range);
    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    inputStream.readVectored(ranges, allocate);

    verify(mockAnalyticsInputStream).readVectored(anyList(), eq(allocate));
  }

  @Test
  public void readFully_withAnalyticsCoreEnabled_delegatesToAnalyticsChannel() throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    byte[] buffer = new byte[100];

    inputStream.readFully(100L, buffer, 0, 100);

    verify(mockAnalyticsInputStream).readFully(100L, buffer, 0, 100);
  }

  @Test
  public void read_withAnalyticsCoreEnabled_delegatesToAnalyticsChannel() throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    when(mockAnalyticsInputStream.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer bb = invocation.getArgument(0);
              bb.put((byte) 42);
              return 1;
            });

    int result = inputStream.read();

    assertThat(result).isEqualTo(42);
    verify(mockAnalyticsInputStream).read(any(ByteBuffer.class));
  }

  @Test
  public void readBuffer_withAnalyticsCoreEnabled_delegatesToAnalyticsChannel() throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    byte[] buf = new byte[10];
    when(mockAnalyticsInputStream.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer bb = invocation.getArgument(0);
              bb.put(new byte[] {1, 2, 3});
              return 3;
            });

    int numRead = inputStream.read(buf, 0, 10);

    assertThat(numRead).isEqualTo(3);
    assertThat(buf[0]).isEqualTo((byte) 1);
    assertThat(buf[1]).isEqualTo((byte) 2);
    assertThat(buf[2]).isEqualTo((byte) 3);
    verify(mockAnalyticsInputStream).read(any(ByteBuffer.class));
  }

  @Test
  public void close_withAnalyticsCoreEnabled_closesAnalyticsChannel() throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.getAnalyticsCoreGcsFs()).thenReturn(mockAnalyticsGcsFs);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);
    when(mockInputStreamStatistics.trackDuration(any(String.class), anyLong()))
        .thenReturn(mockDurationTracker);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    inputStream.close();

    verify(mockAnalyticsInputStream).close();
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailEnabled_requestsMetadataAndUsesIt()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThat(inputStream).isNotNull();
    verify(mockGcsFs).getFileInfoObject(gcsPath);
    ArgumentCaptor<GcsFileInfo> gcsFileInfoCaptor = ArgumentCaptor.forClass(GcsFileInfo.class);
    verify(mockGhfs).createAnalyticsCoreInputStream(gcsFileInfoCaptor.capture());
    GcsFileInfo gcsFileInfo = gcsFileInfoCaptor.getValue();
    assertThat(gcsFileInfo.getUri()).isEqualTo(gcsPath);
    assertThat(gcsFileInfo.getItemInfo().getSize()).isEqualTo(1000L);
    assertThat(gcsFileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo("test-bucket");
    assertThat(gcsFileInfo.getItemInfo().getItemId().getObjectName())
        .isEqualTo(Optional.of("test-file"));
    assertThat(gcsFileInfo.getItemInfo().getItemId().getContentGeneration())
        .isEqualTo(Optional.of(1L));
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsItemId.class));
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailEnabled_missingObject_throwsFileNotFound()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGcsFs.getFileInfoObject(gcsPath))
        .thenReturn(
            FileInfo.fromItemInfo(
                GoogleCloudStorageItemInfo.createNotFound(
                    new StorageResourceId("test-bucket", "test-file"))));

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class,
            () -> GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics));

    assertThat(thrown).hasMessageThat().contains(gcsPath.toString());
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsFileInfo.class));
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsItemId.class));
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailDisabled_doesNotRequestMetadata()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsItemId.class)))
        .thenReturn(mockAnalyticsInputStream);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThat(inputStream).isNotNull();
    verify(mockGcsFs, never()).getFileInfoObject(any());
    ArgumentCaptor<GcsItemId> gcsItemIdCaptor = ArgumentCaptor.forClass(GcsItemId.class);
    verify(mockGhfs).createAnalyticsCoreInputStream(gcsItemIdCaptor.capture());
    GcsItemId gcsItemId = gcsItemIdCaptor.getValue();
    assertThat(gcsItemId.getBucketName()).isEqualTo("test-bucket");
    assertThat(gcsItemId.getObjectName()).isEqualTo(Optional.of("test-file"));
    assertThat(gcsItemId.getContentGeneration()).isEqualTo(Optional.empty());
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsFileInfo.class));
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailDisabled_directoryPath_throwsIAE()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    URI directoryPath = URI.create("gs://test-bucket/test-dir/");

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () -> GoogleHadoopFSInputStream.create(mockGhfs, directoryPath, statistics));

    assertThat(thrown).hasMessageThat().contains("Cannot open a directory for reading");
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsItemId.class));
  }

  @Test
  public void seekAndRead_withAnalyticsCoreEnabled_fastFailDisabled_doNotRequestMetadata()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsItemId.class)))
        .thenReturn(mockAnalyticsInputStream);
    when(mockAnalyticsInputStream.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer bb = invocation.getArgument(0);
              bb.put((byte) 42);
              return 1;
            });
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    // The size is unknown, so seeking can't be validated against it and must not fetch it.
    inputStream.seek(5000L);
    int result = inputStream.read();

    assertThat(result).isEqualTo(42);
    verify(mockAnalyticsInputStream).seek(5000L);
    verify(mockAnalyticsInputStream).read(any(ByteBuffer.class));
    verify(mockGcsFs, never()).getFileInfoObject(any());
  }

  @Test
  public void readVectored_withAnalyticsCoreEnabled_fastFailDisabled_doesNotRequestMetadata()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsItemId.class)))
        .thenReturn(mockAnalyticsInputStream);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    FileRange range = FileRange.createFileRange(5000L, 100);
    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    inputStream.readVectored(List.of(range), allocate);

    // The range can't be validated against the unknown size, so it is delegated as-is.
    verify(mockAnalyticsInputStream).readVectored(anyList(), eq(allocate));
    assertThat(range.getData().isCompletedExceptionally()).isFalse();
    verify(mockGcsFs, never()).getFileInfoObject(any());
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailEnabled_usesLookupAnalyticsCoreFileInfo()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-file")
            .setContentGeneration(7L)
            .build();
    GcsFileInfo acFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(itemId)
                    .setSize(1024L)
                    .setContentGeneration(7L)
                    .build())
            .setUri(gcsPath)
            .setAttributes(Map.of())
            .build();
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.lookupAnalyticsCoreFileInfo(gcsPath)).thenReturn(acFileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(acFileInfo)).thenReturn(mockAnalyticsInputStream);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThat(inputStream).isNotNull();
    verify(mockGhfs).lookupAnalyticsCoreFileInfo(gcsPath);
    verify(mockGhfs).createAnalyticsCoreInputStream(acFileInfo);
    verify(mockGcsFs, never()).getFileInfoObject(any());
    verify(mockGhfs, never()).createAnalyticsCoreInputStream(any(GcsItemId.class));
  }

  @Test
  public void
      create_withAnalyticsCoreEnabled_fastFailEnabled_acFileNotFound_doesNotFallBackToLegacy()
          throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.lookupAnalyticsCoreFileInfo(gcsPath))
        .thenThrow(new FileNotFoundException("Item not found: " + gcsPath));

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class,
            () -> GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics));

    assertThat(thrown).hasMessageThat().contains("Item not found: " + gcsPath);
    verify(mockGcsFs, never()).getFileInfoObject(any());
  }

  @Test
  public void
      create_withAnalyticsCoreEnabled_fastFailDisabled_lazySizeUsesLookupAnalyticsCoreFileInfo()
          throws IOException {
    GcsFileInfo acFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("test-bucket")
                            .setObjectName("test-file")
                            .build())
                    .setSize(2048L)
                    .build())
            .setUri(gcsPath)
            .setAttributes(Map.of())
            .build();
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsItemId.class)))
        .thenReturn(mockAnalyticsInputStream);
    when(mockGhfs.lookupAnalyticsCoreFileInfo(gcsPath)).thenReturn(acFileInfo);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    SeekableByteChannel channel = inputStream.getChannel();

    verify(mockGhfs, never()).lookupAnalyticsCoreFileInfo(any());
    assertThat(((GcsAnalyticsCoreInputStreamWrapper) channel).size()).isEqualTo(2048L);
    assertThat(((GcsAnalyticsCoreInputStreamWrapper) channel).size()).isEqualTo(2048L);
    verify(mockGhfs, times(1)).lookupAnalyticsCoreFileInfo(gcsPath);
    verify(mockGcsFs, never()).getFileInfoObject(any());
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailDisabled_lazySizeFallsBackWhenAcReturnsNull()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockReadChannelOptions.isFastFailOnNotFoundEnabled()).thenReturn(false);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsItemId.class)))
        .thenReturn(mockAnalyticsInputStream);
    when(mockGhfs.lookupAnalyticsCoreFileInfo(gcsPath)).thenReturn(null);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    long resolvedSize = ((GcsAnalyticsCoreInputStreamWrapper) inputStream.getChannel()).size();

    assertThat(resolvedSize).isEqualTo(1000L);
    verify(mockGhfs).lookupAnalyticsCoreFileInfo(gcsPath);
    verify(mockGcsFs).getFileInfoObject(gcsPath);
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_resolvesDecodedObjectAndPreservesGeneration()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    URI encodedUri = URI.create("gs://test-bucket/dir/a%25c.parquet");
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("dir/a%c.parquet").build();
    GcsFileInfo expectedInfo =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("test-bucket")
                            .setObjectName("dir/a%c.parquet")
                            .setContentGeneration(42L)
                            .build())
                    .setSize(512L)
                    .setContentGeneration(42L)
                    .build())
            .setUri(encodedUri)
            .setAttributes(Map.of())
            .build();
    when(mockAnalyticsGcsFs.getFileInfoObject(expectedItemId)).thenReturn(expectedInfo);

    GcsFileInfo actual = fs.lookupAnalyticsCoreFileInfo(encodedUri);

    assertThat(actual).isEqualTo(expectedInfo);
    assertThat(actual.getItemInfo().getItemId().getContentGeneration()).isEqualTo(Optional.of(42L));
    verify(mockAnalyticsGcsFs).getFileInfoObject(expectedItemId);
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_directoryOrBucket_throwsIAEWithoutCallingAc()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);

    URI dirUri = URI.create("gs://test-bucket/dir/");
    URI bucketUri = URI.create("gs://test-bucket/");
    IllegalArgumentException dirThrown =
        assertThrows(IllegalArgumentException.class, () -> fs.lookupAnalyticsCoreFileInfo(dirUri));
    assertThat(dirThrown).hasMessageThat().contains("Cannot open a directory for reading");
    assertThrows(IllegalArgumentException.class, () -> fs.lookupAnalyticsCoreFileInfo(bucketUri));

    verifyNoInteractions(mockAnalyticsGcsFs);
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_slashlessDirAndNonExistent_throwsLegacyFNF()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    URI slashlessDir = URI.create("gs://test-bucket/dir");
    FileNotFoundException acNotFound = new FileNotFoundException("Location does not exist");
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class))).thenThrow(acNotFound);

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class, () -> fs.lookupAnalyticsCoreFileInfo(slashlessDir));

    assertThat(thrown).hasMessageThat().isEqualTo("Item not found: " + slashlessDir);
    assertThat(thrown).hasCauseThat().isSameInstanceAs(acNotFound);

    GcsItemId notExistsId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("missing").build();
    URI missingUri = URI.create("gs://test-bucket/missing");
    doReturn(GcsFileInfo.createNotFound(notExistsId))
        .when(mockAnalyticsGcsFs)
        .getFileInfoObject(notExistsId);

    FileNotFoundException notExistsThrown =
        assertThrows(FileNotFoundException.class, () -> fs.lookupAnalyticsCoreFileInfo(missingUri));
    assertThat(notExistsThrown).hasMessageThat().isEqualTo("Item not found: " + missingUri);
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_nullAcOrInvalidAcUri_returnsNullForLegacyFallback()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    assertThat(fs.lookupAnalyticsCoreFileInfo(gcsPath)).isNull();

    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class)))
        .thenThrow(new IllegalArgumentException("Illegal character in path"));

    assertThat(fs.lookupAnalyticsCoreFileInfo(URI.create("gs://test-bucket/a%20b.parquet")))
        .isNull();
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_accessDenied_propagatesWithoutFallback()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class)))
        .thenThrow(new AccessDeniedException(gcsPath.toString()));

    assertThrows(AccessDeniedException.class, () -> fs.lookupAnalyticsCoreFileInfo(gcsPath));
  }

  @Test
  public void
      lookupAnalyticsCoreFileInfo_requesterPaysMissingUserProject_withUserProject_returnsNull()
          throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    stubAnalyticsCoreUserProject("billing-project");
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class)))
        .thenThrow(
            new IOException(
                "Error during metadata lookup to GCS",
                new RuntimeException(ApiErrorExtractor.USER_PROJECT_MISSING_MESSAGE)));

    assertThat(fs.lookupAnalyticsCoreFileInfo(gcsPath)).isNull();
  }

  @Test
  public void
      lookupAnalyticsCoreFileInfo_requesterPaysJsonOrCaseInsensitiveError_withUserProject_returnsNull()
          throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    stubAnalyticsCoreUserProject("billing-project");

    GoogleJsonError jsonError = new GoogleJsonError();
    jsonError.setCode(HttpStatusCodes.STATUS_CODE_BAD_REQUEST);
    jsonError.setMessage(ApiErrorExtractor.USER_PROJECT_MISSING_MESSAGE);
    GoogleJsonResponseException jsonException =
        new GoogleJsonResponseException(
            new HttpResponseException.Builder(
                HttpStatusCodes.STATUS_CODE_BAD_REQUEST,
                ApiErrorExtractor.USER_PROJECT_MISSING_MESSAGE,
                new HttpHeaders()),
            jsonError);
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class))).thenThrow(jsonException);
    assertThat(fs.lookupAnalyticsCoreFileInfo(gcsPath)).isNull();

    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class)))
        .thenThrow(new IOException("Billing required for Requester Pays bucket"));
    assertThat(fs.lookupAnalyticsCoreFileInfo(gcsPath)).isNull();
  }

  @Test
  public void lookupAnalyticsCoreFileInfo_nonRequesterPaysIOException_withUserProject_propagates()
      throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    stubAnalyticsCoreUserProject("billing-project");

    IOException nonRequesterPays =
        new IOException((String) null, new IOException("connection reset by peer"));
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class))).thenThrow(nonRequesterPays);
    IOException thrown =
        assertThrows(IOException.class, () -> fs.lookupAnalyticsCoreFileInfo(gcsPath));
    assertThat(thrown).isSameInstanceAs(nonRequesterPays);
  }

  private void stubAnalyticsCoreUserProject(String userProjectId) {
    when(mockAnalyticsGcsFs.getFileSystemOptions())
        .thenReturn(
            GcsFileSystemOptions.builder()
                .setGcsClientOptions(
                    GcsClientOptions.builder()
                        .setGcsReadOptions(
                            GcsReadOptions.builder().setUserProjectId(userProjectId).build())
                        .build())
                .build());
  }

  @Test
  public void
      lookupAnalyticsCoreFileInfo_requesterPaysMissingUserProject_withoutUserProject_propagates()
          throws IOException {
    GoogleHadoopFileSystem fs = createInitializedFsWithInMemoryGcs();
    fs.setAnalyticsCoreGcsFs(mockAnalyticsGcsFs);
    when(mockAnalyticsGcsFs.getFileSystemOptions())
        .thenReturn(GcsFileSystemOptions.builder().build());
    IOException requesterPaysException =
        new IOException(
            "Error during metadata lookup to GCS",
            new RuntimeException(ApiErrorExtractor.USER_PROJECT_MISSING_MESSAGE));
    when(mockAnalyticsGcsFs.getFileInfoObject(any(GcsItemId.class)))
        .thenThrow(requesterPaysException);

    IOException thrown =
        assertThrows(IOException.class, () -> fs.lookupAnalyticsCoreFileInfo(gcsPath));
    assertThat(thrown).isSameInstanceAs(requesterPaysException);
  }

  @Test
  public void create_withAnalyticsCoreEnabled_fastFailEnabled_fallsBackToLegacyWhenAcReturnsNull()
      throws IOException {
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(true);
    when(mockGhfs.lookupAnalyticsCoreFileInfo(gcsPath)).thenReturn(null);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGhfs.createAnalyticsCoreInputStream(any(GcsFileInfo.class)))
        .thenReturn(mockAnalyticsInputStream);

    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThat(inputStream).isNotNull();
    verify(mockGhfs).lookupAnalyticsCoreFileInfo(gcsPath);
    verify(mockGcsFs).getFileInfoObject(gcsPath);
    verify(mockGhfs).createAnalyticsCoreInputStream(any(GcsFileInfo.class));
  }

  private GoogleHadoopFileSystem createInitializedFsWithInMemoryGcs() throws IOException {
    GoogleCloudStorageFileSystem fakeGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            InMemoryGoogleCloudStorage::new,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(fakeGcsFs);
    fs.initialize(URI.create("gs://test-bucket/"), new Configuration(false));
    return fs;
  }
}
