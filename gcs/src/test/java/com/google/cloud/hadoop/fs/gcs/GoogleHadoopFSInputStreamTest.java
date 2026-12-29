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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.core.GoogleCloudStorageInputStream;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.GenerationPinnedSeekableByteChannel;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.util.ITraceFactory;
import com.google.cloud.hadoop.util.ITraceOperation;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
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
  @Mock private GoogleCloudStorage mockGcs;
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
  private VectoredIOImpl vectoredIO;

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
    if (vectoredIO != null) {
      vectoredIO.close();
      vectoredIO = null;
    }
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
  public void readVectored_fastFailDisabled_usesAlreadyPinnedChannelGenerationWithoutSizeCall()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions = setUpDefaultVectoredRead(/* fastFail= */ false);
    byte[] data = "0123456789abcdefghij".getBytes(StandardCharsets.UTF_8);
    StorageResourceId pinnedId = new StorageResourceId("test-bucket", "test-file", 42L);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(primaryChannel.getGeneration()).thenReturn(42L);
    when(mockGcsFs.open(eq(gcsPath), eq(readOptions))).thenReturn(primaryChannel);
    when(mockGcs.open(eq(pinnedId), any())).thenAnswer(inv -> newByteArrayChannel(data));
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    FileRange range = FileRange.createFileRange(2L, 5);
    inputStream.readVectored(List.of(range), ByteBuffer::allocate);

    ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
    assertThat(result.array()).isEqualTo("23456".getBytes(StandardCharsets.UTF_8));
    verify(primaryChannel, never()).size();
    verify(mockGcs).open(eq(pinnedId), any());
    verify(mockGcsFs, times(1)).open(eq(gcsPath), any());
  }

  @Test
  public void readVectored_fastFailDisabled_fetchesGenerationOnceWhenUnpinnedAndReusesIt()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions = setUpDefaultVectoredRead(/* fastFail= */ false);
    byte[] data = "0123456789abcdefghij".getBytes(StandardCharsets.UTF_8);
    StorageResourceId pinnedId = new StorageResourceId("test-bucket", "test-file", 42L);
    AtomicLong generation = new AtomicLong(StorageResourceId.UNKNOWN_GENERATION_ID);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(primaryChannel.getGeneration()).thenAnswer(inv -> generation.get());
    when(primaryChannel.size())
        .thenAnswer(
            inv -> {
              generation.set(42L);
              return (long) data.length;
            });
    when(mockGcsFs.open(eq(gcsPath), eq(readOptions))).thenReturn(primaryChannel);
    when(mockGcs.open(eq(pinnedId), any())).thenAnswer(inv -> newByteArrayChannel(data));
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    FileRange firstRange = FileRange.createFileRange(0L, 4);
    inputStream.readVectored(List.of(firstRange), ByteBuffer::allocate);
    assertThat(firstRange.getData().get(5, TimeUnit.SECONDS).array())
        .isEqualTo("0123".getBytes(StandardCharsets.UTF_8));

    FileRange secondRange = FileRange.createFileRange(4L, 4);
    inputStream.readVectored(List.of(secondRange), ByteBuffer::allocate);
    assertThat(secondRange.getData().get(5, TimeUnit.SECONDS).array())
        .isEqualTo("4567".getBytes(StandardCharsets.UTF_8));

    verify(primaryChannel, times(1)).size();
    verify(mockGcs, times(2)).open(eq(pinnedId), any());
    verify(mockGcsFs, times(1)).open(eq(gcsPath), any());
  }

  @Test
  public void readVectored_fastFailDisabled_missingObject_throwsAndOpensNoRangeChannels()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions = setUpDefaultVectoredRead(/* fastFail= */ false);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(primaryChannel.getGeneration()).thenReturn(StorageResourceId.UNKNOWN_GENERATION_ID);
    when(primaryChannel.size()).thenThrow(new FileNotFoundException("not found"));
    when(mockGcsFs.open(eq(gcsPath), eq(readOptions))).thenReturn(primaryChannel);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    assertThrows(
        FileNotFoundException.class,
        () ->
            inputStream.readVectored(
                List.of(FileRange.createFileRange(0L, 5)), ByteBuffer::allocate));

    verify(mockDurationTracker).failed();
    verify(mockGcs, never()).open(any(StorageResourceId.class), any());
    verify(mockGcsFs, times(1)).open(eq(gcsPath), any());
  }

  @Test
  public void readVectored_fastFailDisabled_nonPositiveGenerationAfterSize_throwsIOException()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions = setUpDefaultVectoredRead(/* fastFail= */ false);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(primaryChannel.getGeneration()).thenReturn(0L);
    when(primaryChannel.size()).thenReturn(100L);
    when(mockGcsFs.open(eq(gcsPath), eq(readOptions))).thenReturn(primaryChannel);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    IOException thrown =
        assertThrows(
            IOException.class,
            () ->
                inputStream.readVectored(
                    List.of(FileRange.createFileRange(0L, 5)), ByteBuffer::allocate));

    assertThat(thrown).hasMessageThat().contains("Failed to resolve a valid generation");
    verify(mockGcs, never()).open(any(StorageResourceId.class), any());
    verify(mockGcsFs, times(1)).open(eq(gcsPath), any());
  }

  @Test
  public void readVectored_fastFailDisabled_whenClosed_throwsAndDoesNotFetchSize()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions = setUpDefaultVectoredRead(/* fastFail= */ false);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(primaryChannel.getGeneration()).thenReturn(StorageResourceId.UNKNOWN_GENERATION_ID);
    when(mockGcsFs.open(eq(gcsPath), eq(readOptions))).thenReturn(primaryChannel);
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);
    inputStream.close();

    assertThrows(
        IOException.class,
        () ->
            inputStream.readVectored(
                List.of(FileRange.createFileRange(0L, 5)), ByteBuffer::allocate));

    verify(primaryChannel, never()).size();
    verify(mockGcs, never()).open(any(StorageResourceId.class), any());
    verify(mockGcsFs, times(1)).open(eq(gcsPath), any());
  }

  @Test
  public void readVectored_fastFailEnabled_usesFileInfoWithoutCheckingChannelGeneration()
      throws Exception {
    setUpDefaultVectoredRead(/* fastFail= */ true);
    byte[] data = "0123456789abcdefghij".getBytes(StandardCharsets.UTF_8);
    GenerationPinnedSeekableByteChannel primaryChannel =
        mock(GenerationPinnedSeekableByteChannel.class);
    when(mockGcsFs.getFileInfoObject(gcsPath)).thenReturn(fileInfo);
    when(mockGcsFs.open(eq(fileInfo), any()))
        .thenAnswer(
            inv -> {
              GoogleCloudStorageReadOptions options = inv.getArgument(1);
              return options.isReadExactRequestedBytesEnabled()
                  ? newByteArrayChannel(data)
                  : primaryChannel;
            });
    GoogleHadoopFSInputStream inputStream =
        GoogleHadoopFSInputStream.create(mockGhfs, gcsPath, statistics);

    FileRange range = FileRange.createFileRange(3L, 4);
    inputStream.readVectored(List.of(range), ByteBuffer::allocate);

    ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
    assertThat(result.array()).isEqualTo("3456".getBytes(StandardCharsets.UTF_8));
    verify(mockGcsFs, times(2)).open(eq(fileInfo), any());
    verify(primaryChannel, never()).size();
    verify(primaryChannel, never()).getGeneration();
    verify(mockGcs, never()).open(any(StorageResourceId.class), any());
  }

  private GoogleCloudStorageReadOptions setUpDefaultVectoredRead(boolean fastFail) {
    GoogleCloudStorageReadOptions readOptions =
        GoogleCloudStorageReadOptions.builder().setFastFailOnNotFoundEnabled(fastFail).build();
    vectoredIO = new VectoredIOImpl(VectoredReadOptions.DEFAULT, globalStorageStatistics);
    when(mockGhfs.isAnalyticsCoreEnabled()).thenReturn(false);
    when(mockCloudStorageOptions.getReadChannelOptions()).thenReturn(readOptions);
    when(mockGhfs.getVectoredIOSupplier()).thenReturn(() -> vectoredIO);
    when(mockGcsFs.getGcs()).thenReturn(mockGcs);
    return readOptions;
  }

  private static SeekableByteChannel newByteArrayChannel(byte[] data) {
    return new SeekableByteChannel() {
      private int position = 0;
      private boolean open = true;

      @Override
      public int read(ByteBuffer dst) {
        if (position >= data.length) {
          return -1;
        }
        int toRead = Math.min(dst.remaining(), data.length - position);
        dst.put(data, position, toRead);
        position += toRead;
        return toRead;
      }

      @Override
      public int write(ByteBuffer src) {
        throw new UnsupportedOperationException();
      }

      @Override
      public long position() {
        return position;
      }

      @Override
      public SeekableByteChannel position(long newPosition) {
        position = (int) newPosition;
        return this;
      }

      @Override
      public long size() {
        return data.length;
      }

      @Override
      public SeekableByteChannel truncate(long size) {
        throw new UnsupportedOperationException();
      }

      @Override
      public boolean isOpen() {
        return open;
      }

      @Override
      public void close() {
        open = false;
      }
    };
  }
}
