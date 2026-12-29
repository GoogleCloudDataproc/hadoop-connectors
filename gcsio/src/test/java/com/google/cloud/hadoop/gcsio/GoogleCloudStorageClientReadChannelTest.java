/*
 * Copyright 2023 Google LLC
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

import static com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.assertByteArrayEquals;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.api.core.SettableApiFuture;
import com.google.cloud.ReadChannel;
import com.google.cloud.hadoop.gcsio.FakeReadChannel.REQUEST_TYPE;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions.Fadvise;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper;
import com.google.cloud.hadoop.util.GrpcErrorTypeExtractor;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.protobuf.ByteString;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Random;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

@RunWith(JUnit4.class)
public class GoogleCloudStorageClientReadChannelTest {

  private static final String V1_BUCKET_NAME = "bucket-name";
  private static final String OBJECT_NAME = "object-name";
  private static final int CHUNK_SIZE = FakeReadChannel.CHUNK_SIZE;
  private static final int OBJECT_SIZE = 5 * 1024 * 1024;
  private static final int IN_PLACE_SEEK_LIMIT = 5;
  private static final StorageResourceId RESOURCE_ID =
      new StorageResourceId(V1_BUCKET_NAME, OBJECT_NAME);
  private static final ByteString CONTENT =
      GoogleCloudStorageTestHelper.createTestData(OBJECT_SIZE);

  private static final GoogleCloudStorageReadOptions DEFAULT_READ_OPTION =
      GoogleCloudStorageReadOptions.builder()
          .setFadvise(Fadvise.RANDOM)
          .setGrpcChecksumsEnabled(true)
          .setInplaceSeekLimit(IN_PLACE_SEEK_LIMIT)
          .setMinRangeRequestSize(FakeReadChannel.CHUNK_SIZE)
          .build();

  private static final GoogleCloudStorageItemInfo DEFAULT_ITEM_INFO =
      GoogleCloudStorageItemInfo.createObject(
          RESOURCE_ID,
          /* creationTime= */ 10L,
          /* modificationTime= */ 15L,
          /* size= */ OBJECT_SIZE,
          /* contentType= */ "text/plain",
          /* contentEncoding= */ "text",
          /* metadata= */ null,
          /* contentGeneration= */ 1,
          /* metaGeneration= */ 2L,
          /* verificationAttributes= */ null);

  private ReadChannel fakeReadChannel;
  private Storage mockedStorage = mock(Storage.class);

  private GoogleCloudStorageClientReadChannel readChannel;

  @Before
  public void setUp() throws IOException {
    fakeReadChannel = spy(new FakeReadChannel(CONTENT));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
  }

  @Test
  public void inValidSeekPositions() {
    int seekPosition = -1;
    assertThrows(EOFException.class, () -> readChannel.position(seekPosition));
    assertThrows(EOFException.class, () -> readChannel.position(OBJECT_SIZE));
  }

  @Test
  public void readThrowsClosedChannel() throws IOException {
    readChannel.close();
    assertThrows(ClosedChannelException.class, () -> readChannel.read(ByteBuffer.allocate(1)));
  }

  @Test
  public void closingClosedChannel() throws IOException {
    readChannel.read(ByteBuffer.allocate(1));
    readChannel.close();
    readChannel.close();
    readChannel.close();
    // Channel's close was closed only once.
    verify(fakeReadChannel, times(1)).close();
  }

  @Test
  public void readSingleChunkSuccess() throws IOException {
    int readBytes = 100;
    fakeReadChannel = spy(new FakeReadChannel(CONTENT));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
    int startPosition = 0;
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);

    ByteBuffer buffer = ByteBuffer.allocate(readBytes);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, readBytes);
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).read(any());

    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void readMultipleChunkSuccessSequential() throws IOException {
    int chunksToRead = 2;
    int chunkSize = FakeReadChannel.CHUNK_SIZE;
    int readBytes = chunksToRead * chunkSize;
    fakeReadChannel = spy(new FakeReadChannel(CONTENT));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    GoogleCloudStorageClientReadChannel readChannel =
        getJavaStorageChannel(
            DEFAULT_ITEM_INFO,
            GoogleCloudStorageReadOptions.builder()
                .setFadvise(Fadvise.SEQUENTIAL)
                .setGrpcChecksumsEnabled(true)
                .setInplaceSeekLimit(5)
                .setMinRangeRequestSize(chunkSize)
                .build());
    int startPosition = 0;
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);

    ByteBuffer buffer = ByteBuffer.allocate(readBytes);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, readBytes);

    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(chunksToRead)).read(any());

    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void readFullObject() throws IOException {
    int chunkSize = FakeReadChannel.CHUNK_SIZE;
    long startPosition = 0;
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);
    int totalBytesRead = 0;
    ByteBuffer buffer = ByteBuffer.allocate(chunkSize);
    while (totalBytesRead < OBJECT_SIZE) {
      readChannel.position(totalBytesRead);
      assertThat(readChannel.position()).isEqualTo(totalBytesRead);
      buffer.clear();
      readChannel.read(buffer);
      verifyContent(buffer, totalBytesRead, chunkSize);
      totalBytesRead += buffer.limit();
    }

    verify(fakeReadChannel, times(OBJECT_SIZE / chunkSize)).seek(anyLong());
    verify(fakeReadChannel, times(OBJECT_SIZE / chunkSize)).limit(anyLong());
    verify(fakeReadChannel, times(OBJECT_SIZE / chunkSize)).setChunkSize(0);
    verify(fakeReadChannel, times(OBJECT_SIZE / chunkSize)).close();
    // read will be called two times for every chunk
    // Content channel will be created with size of a CHUNK
    // First read will provide requested chunk
    // second read will return -1, pointing towards channel limits being breached and new channel
    // will be created subsequently. Although this will not happen for very last chunk.
    verify(fakeReadChannel, times((OBJECT_SIZE / chunkSize * 2) - 1)).read(any());

    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void read_withPositiveGeneration_usesGenerationMatchPrecondition() throws IOException {
    long generation = 12345L;
    GoogleCloudStorageItemInfo itemInfo =
        GoogleCloudStorageItemInfo.createObject(
            new StorageResourceId(V1_BUCKET_NAME, OBJECT_NAME, generation),
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ OBJECT_SIZE,
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "text",
            /* metadata= */ null,
            /* contentGeneration= */ generation,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);

    readChannel = getJavaStorageChannel(itemInfo, DEFAULT_READ_OPTION);
    readChannel.read(ByteBuffer.allocate(1));

    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage).reader(any(BlobId.class), optionsCaptor.capture());

    assertThat(optionsCaptor.getAllValues()).contains(BlobSourceOption.generationMatch(generation));
  }

  @Test
  public void read_withZeroGeneration_doesNotUseGenerationMatchPrecondition() throws IOException {
    long generation = 0L;
    GoogleCloudStorageItemInfo itemInfo =
        GoogleCloudStorageItemInfo.createObject(
            new StorageResourceId(V1_BUCKET_NAME, OBJECT_NAME, generation),
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ OBJECT_SIZE,
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "text",
            /* metadata= */ null,
            /* contentGeneration= */ generation,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);

    readChannel = getJavaStorageChannel(itemInfo, DEFAULT_READ_OPTION);
    readChannel.read(ByteBuffer.allocate(1));

    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage).reader(any(BlobId.class), optionsCaptor.capture());

    assertThat(optionsCaptor.getAllValues())
        .doesNotContain(BlobSourceOption.generationMatch(generation));
  }

  @Test
  public void read_objectNotGzipEncoded_requestsRawStream() throws IOException {
    readChannel.read(ByteBuffer.allocate(1));

    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage).reader(any(BlobId.class), optionsCaptor.capture());

    assertThat(optionsCaptor.getAllValues())
        .contains(BlobSourceOption.shouldReturnRawInputStream(true));
  }

  @Test
  public void read_gzipEncodedObject_requestsDecompressedStream() throws IOException {
    GoogleCloudStorageItemInfo gzipItemInfo =
        GoogleCloudStorageItemInfo.createObject(
            RESOURCE_ID,
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ OBJECT_SIZE,
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "gzip",
            /* metadata= */ null,
            /* contentGeneration= */ 1,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);
    readChannel =
        getJavaStorageChannel(
            gzipItemInfo,
            DEFAULT_READ_OPTION.toBuilder().setGzipEncodingSupportEnabled(true).build());
    readChannel.read(ByteBuffer.allocate(1));

    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage).reader(any(BlobId.class), optionsCaptor.capture());

    assertThat(optionsCaptor.getAllValues())
        .contains(BlobSourceOption.shouldReturnRawInputStream(false));
  }

  @Test
  public void read_lazyMetadata_requestsDecompressedStreamOnceGzipEncodingIsKnown()
      throws IOException {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setGzipEncodingSupportEnabled(true)
            .build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("gzip");
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), any())).thenReturn(mockBlob);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    readChannel.read(ByteBuffer.allocate(1));

    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage, times(2)).reader(any(BlobId.class), optionsCaptor.capture());
    assertThat(optionsCaptor.getAllValues())
        .containsAtLeast(
            BlobSourceOption.shouldReturnRawInputStream(true),
            BlobSourceOption.shouldReturnRawInputStream(false))
        .inOrder();
  }

  @Test
  public void fadviseAuto_onForwardRead_switchesToRandom() throws IOException {
    int chunkSize = FakeReadChannel.CHUNK_SIZE;
    int seekPosition = FakeReadChannel.CHUNK_SIZE * 2;
    GoogleCloudStorageClientReadChannel readChannel =
        getJavaStorageChannel(
            DEFAULT_ITEM_INFO,
            GoogleCloudStorageReadOptions.builder()
                .setFadvise(Fadvise.AUTO)
                .setGrpcChecksumsEnabled(true)
                .setInplaceSeekLimit(5)
                .setMinRangeRequestSize(chunkSize)
                .build());

    ByteBuffer buffer = ByteBuffer.allocate(chunkSize);
    readChannel.read(buffer);
    assertThat(readChannel.randomAccessStatus()).isFalse();
    verifyContent(buffer, 0, chunkSize);

    buffer.clear();
    readChannel.position(seekPosition);
    readChannel.read(buffer);
    assertThat(readChannel.randomAccessStatus()).isTrue();
    verifyContent(buffer, seekPosition, chunkSize);

    verify(fakeReadChannel, times(2)).seek(anyLong());
    verify(fakeReadChannel, times(2)).limit(anyLong());
    verify(fakeReadChannel, times(2)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).close();
    verify(fakeReadChannel, times(2)).read(any());
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void fadviseAuto_onBackwardRead_switchesToRandom() throws IOException {
    int chunkSize = FakeReadChannel.CHUNK_SIZE;
    int seekPosition = FakeReadChannel.CHUNK_SIZE * 2;
    GoogleCloudStorageClientReadChannel readChannel =
        getJavaStorageChannel(
            DEFAULT_ITEM_INFO,
            GoogleCloudStorageReadOptions.builder()
                .setFadvise(Fadvise.AUTO)
                .setGrpcChecksumsEnabled(true)
                .setInplaceSeekLimit(5)
                .setMinRangeRequestSize(chunkSize)
                .build());

    ByteBuffer buffer = ByteBuffer.allocate(chunkSize);
    readChannel.position(seekPosition);
    readChannel.read(buffer);
    assertThat(readChannel.randomAccessStatus()).isFalse();
    verifyContent(buffer, seekPosition, chunkSize);

    buffer.clear();
    readChannel.position(0);
    readChannel.read(buffer);
    assertThat(readChannel.randomAccessStatus()).isTrue();
    verifyContent(buffer, 0, chunkSize);

    verify(fakeReadChannel, times(2)).seek(anyLong());
    verify(fakeReadChannel, times(2)).limit(anyLong());
    verify(fakeReadChannel, times(2)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).close();
    verify(fakeReadChannel, times(2)).read(any());
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void read_withOvershoot_handlesBoundaryWithoutCrashing() throws IOException {
    // Queue READ_CHUNK for the first read, then MORE_THAN_CHANNEL_LENGTH for the second read
    // to force the underlying channel to overshoot the limit by exactly 1 byte.
    fakeReadChannel =
        spy(
            new FakeReadChannel(
                CONTENT,
                ImmutableList.of(REQUEST_TYPE.READ_CHUNK, REQUEST_TYPE.MORE_THAN_CHANNEL_LENGTH)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    // Enforce a minimum chunk size of 10 bytes
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setMinRangeRequestSize(10).build();
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, readOptions);
    readChannel.position(0);

    // First read (Requesting 5 bytes)
    // The channel is opened with a boundary of 10.
    // It successfully reads 5 bytes, leaving 5 valid bytes before the boundary.
    ByteBuffer buffer1 = ByteBuffer.allocate(5);
    int bytesRead1 = readChannel.read(buffer1);
    assertThat(bytesRead1).isEqualTo(5);

    // Second read (Requesting 6 bytes)
    // The FakeReadChannel will return 6 bytes (overshooting the 10-byte limit by 1 byte).
    // With the immediate correction fix, it detects the 1-byte overshoot right away,
    // rewinds the buffer, closes the channel, and automatically opens the next stream
    // to fetch the remaining 1 byte.
    ByteBuffer buffer2 = ByteBuffer.allocate(6);
    int bytesRead2 = readChannel.read(buffer2);
    assertThat(bytesRead2).isEqualTo(6);

    // Third read
    // We pass a fresh buffer
    // Previously, the EOF block would trigger the retroactive overshoot logic
    // and crash with an IllegalArgumentException.
    // Now, it cleanly reads the next 5 bytes from the properly opened second stream!
    ByteBuffer buffer3 = ByteBuffer.allocate(5);
    int bytesRead3 = readChannel.read(buffer3);
    assertThat(bytesRead3).isEqualTo(5);
  }

  @Test
  public void fadviseAutoRandom_onSequentialRead_switchToSequential() throws IOException {
    long blockSize = CHUNK_SIZE;
    GoogleCloudStorageReadOptions readOptions =
        GoogleCloudStorageReadOptions.builder()
            .setFadvise(Fadvise.AUTO_RANDOM)
            .setGrpcChecksumsEnabled(true)
            .setInplaceSeekLimit(5)
            .setMinRangeRequestSize(10)
            .setBlockSize(blockSize)
            .build();
    GoogleCloudStorageClientReadChannel readChannel =
        getJavaStorageChannel(DEFAULT_ITEM_INFO, readOptions);

    int seekPosition = 0;
    int readLength = (int) readOptions.getMinRangeRequestSize();

    for (int i = 0; i < readOptions.getFadviseRequestTrackCount() + 1; i++) {
      ByteBuffer buffer = ByteBuffer.allocate(readLength);
      fakeReadChannel = spy(new FakeReadChannel(CONTENT));
      when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);

      readChannel.position(seekPosition);
      readChannel.read(buffer);
      verifyContent(buffer, seekPosition, readLength);
      if (i < readOptions.getFadviseRequestTrackCount()) {
        assertThat(readChannel.randomAccessStatus()).isTrue();
        verify(fakeReadChannel, times(1)).seek(seekPosition);
        verify(fakeReadChannel, times(1)).limit(seekPosition + readLength);
        verify(fakeReadChannel, times(1)).setChunkSize(0);
      } else {
        assertThat(readChannel.randomAccessStatus()).isFalse();
        verify(fakeReadChannel, times(1)).seek(seekPosition);
        verify(fakeReadChannel, times(1)).limit(seekPosition + blockSize);
        verify(fakeReadChannel, times(1)).setChunkSize(0);
      }

      seekPosition += readLength;
      buffer.clear();
    }
  }

  @Test
  public void footerPrefetch_reused() throws IOException {
    int chunkSize = FakeReadChannel.CHUNK_SIZE;

    // footerSize is the minimumChunkSize
    int footerSize = chunkSize;
    // chunk which starts somewhere within the footer length
    int startPosition = OBJECT_SIZE - (new Random().nextInt(footerSize - 1) + 1);
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);
    int bytesToRead = 1;
    ByteBuffer buffer = ByteBuffer.allocate(bytesToRead);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, bytesToRead);
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).read(any());
    verify(fakeReadChannel, times(1)).close();
    // another request within the footer will not result into `read` and served via cache
    startPosition = OBJECT_SIZE - new Random().nextInt(footerSize);
    readChannel.position(startPosition);
    buffer.clear();
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, bytesToRead);

    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void read_whenBufferIsEmpty() throws IOException {
    ByteBuffer emptyBuffer = ByteBuffer.wrap(new byte[0]);
    readChannel.read(emptyBuffer);
    assertThat(readChannel.read(emptyBuffer)).isEqualTo(0);
  }

  @Test
  public void read_whenPositionIsEqualToSize() throws IOException {
    readChannel =
        getJavaStorageChannel(
            GoogleCloudStorageItemInfo.createObject(
                RESOURCE_ID,
                /* creationTime= */ 10L,
                /* modificationTime= */ 15L,
                /* size= */ 0,
                /* contentType= */ "text/plain",
                /* contentEncoding= */ "text",
                /* metadata= */ null,
                /* contentGeneration= */ 1,
                /* metaGeneration= */ 2L,
                /* verificationAttributes= */ null),
            GoogleCloudStorageReadOptions.DEFAULT);

    ByteBuffer readBuffer = ByteBuffer.wrap(new byte[1]);
    assertThat(readChannel.position()).isEqualTo(readChannel.size());
    assertThat(readChannel.read(readBuffer)).isEqualTo(-1);
  }

  @Test
  public void gzipEncodedObject_throwWhileChannelCreation() {
    assertThrows(
        IOException.class,
        () ->
            getJavaStorageChannel(
                GoogleCloudStorageItemInfo.createObject(
                    RESOURCE_ID,
                    /* creationTime= */ 10L,
                    /* modificationTime= */ 15L,
                    /* size= */ 0,
                    /* contentType= */ "text/plain",
                    /* contentEncoding= */ "gzip",
                    /* metadata= */ null,
                    /* contentGeneration= */ 1,
                    /* metaGeneration= */ 2L,
                    /* verificationAttributes= */ null),
                GoogleCloudStorageReadOptions.DEFAULT));
  }

  @Test
  public void verifyInPlaceSeek() throws IOException {
    int startPosition = 0;
    int bytesToRead = 100;
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);
    ByteBuffer buffer = ByteBuffer.allocate(bytesToRead);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, bytesToRead);
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).limit(anyLong());

    buffer.clear();
    int seekPosition =
        startPosition + bytesToRead + IN_PLACE_SEEK_LIMIT; // within the in placeSeek limit
    readChannel.position(seekPosition);
    readChannel.read(buffer);
    // Total 3 read calls
    // 2 for actual read operation, 1 for in place seek.
    verify(fakeReadChannel, times(3)).read(any());
    verify(fakeReadChannel, times(0)).close();

    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void readThrowException() throws IOException {
    fakeReadChannel =
        spy(new FakeReadChannel(CONTENT, ImmutableList.of(REQUEST_TYPE.READ_EXCEPTION)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);

    int startPosition = 0;
    readChannel.position(startPosition);
    assertThrows(IOException.class, () -> readChannel.read(ByteBuffer.allocate(1)));
  }

  @Test
  public void closeThrowsException() throws IOException {
    fakeReadChannel =
        spy(
            new FakeReadChannel(CONTENT) {
              @Override
              public void close() {
                throw new RuntimeException("Runtime exception while closing content Channel");
              }
            });
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
    readChannel.read(ByteBuffer.allocate(CHUNK_SIZE));
    readChannel.close();
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).read(any());
    verify(fakeReadChannel, times(1)).close();
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void partialReadThrows() throws IOException {
    int readBytes = 10;
    int partialByteRead = readBytes / 2;
    fakeReadChannel =
        spy(new FakeReadChannel(CONTENT, ImmutableList.of(REQUEST_TYPE.PARTIAL_READ)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);

    // Read partial content
    ByteBuffer buffer = ByteBuffer.allocate(readBytes);
    assertThrows(IOException.class, () -> readChannel.read(buffer));
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verify(fakeReadChannel, times(1)).setChunkSize(0);
    verify(fakeReadChannel, times(1)).read(any());
    verify(fakeReadChannel, times(1)).close();
    assertThat(buffer.position()).isEqualTo(partialByteRead);
    assertThat(readChannel.position()).isEqualTo(partialByteRead);
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void readThrowsEventuallyPass() throws IOException {
    int readBytes = 10;
    int partialByteRead = readBytes / 2;
    fakeReadChannel =
        spy(
            new FakeReadChannel(
                CONTENT, ImmutableList.of(REQUEST_TYPE.PARTIAL_READ, REQUEST_TYPE.READ_CHUNK)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);

    // Read partial content
    ByteBuffer buffer = ByteBuffer.allocate(readBytes);
    assertThrows(IOException.class, () -> readChannel.read(buffer));
    assertThat(buffer.position()).isEqualTo(partialByteRead);
    assertThat(readChannel.position()).isEqualTo(partialByteRead);

    // subsequent read successful
    readChannel.read(buffer);
    verify(fakeReadChannel, times(2)).seek(anyLong());
    verify(fakeReadChannel, times(2)).limit(anyLong());
    verify(fakeReadChannel, times(2)).setChunkSize(0);
    verify(fakeReadChannel, times(2)).read(any());
    verify(fakeReadChannel, times(1)).close();
    assertThat(buffer.position()).isEqualTo(readBytes);
    verifyContent(buffer, 0, readBytes);
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void contentChannelCreationException() throws IOException {
    fakeReadChannel =
        spy(
            new FakeReadChannel(CONTENT) {
              @Override
              public void seek(long seek) throws IOException {
                throw new IOException(
                    "Intentionally triggered while setting position for content channel");
              }
            });
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
    assertThrows(IOException.class, () -> readChannel.read(ByteBuffer.allocate(1)));
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verifyNoMoreInteractions(fakeReadChannel);

    fakeReadChannel =
        spy(
            new FakeReadChannel(CONTENT) {
              @Override
              public ReadChannel limit(long seek) {
                throw new RuntimeException(
                    "Intentionally triggered while setting position for content channel");
              }
            });
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
    assertThrows(IOException.class, () -> readChannel.read(ByteBuffer.allocate(1)));
    verify(fakeReadChannel, times(1)).seek(anyLong());
    verify(fakeReadChannel, times(1)).limit(anyLong());
    verifyNoMoreInteractions(fakeReadChannel);
  }

  @Test
  public void requestRangeOverlapWithCachedFooter() throws IOException {
    int chunkSize = FakeReadChannel.CHUNK_SIZE;
    // footerSize is the minimumChunkSize
    int footerSize = chunkSize;
    // chunk which starts somewhere within the footer length
    int startPosition = OBJECT_SIZE - footerSize;
    fakeReadChannel = spy(new FakeReadChannel(CONTENT));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);
    readChannel.position(startPosition);
    assertThat(readChannel.position()).isEqualTo(startPosition);
    ByteBuffer buffer = ByteBuffer.allocate(chunkSize);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, chunkSize);

    startPosition = startPosition - 1;
    buffer.clear();
    readChannel.position(startPosition);
    readChannel.read(buffer);
    verifyContent(buffer, startPosition, chunkSize);
    ArgumentCaptor<Long> seekValue = ArgumentCaptor.forClass(Long.class);
    ArgumentCaptor<Long> limitValue = ArgumentCaptor.forClass(Long.class);
    verify(fakeReadChannel, times(2)).seek(seekValue.capture());
    verify(fakeReadChannel, times(2)).limit(limitValue.capture());
    verify(fakeReadChannel, times(2)).setChunkSize(0);
    verify(fakeReadChannel, times(3)).read(any());
    verify(fakeReadChannel, times(2)).close();
    // First request fetched full footer
    assertThat(seekValue.getAllValues().get(0)).isEqualTo(OBJECT_SIZE - footerSize);
    assertThat(limitValue.getAllValues().get(0)).isEqualTo(OBJECT_SIZE);
    // Second request although requested for whole 1024 bytes
    // but fetches only 1 byte from contentChannel
    // rest is served from cached footer
    assertThat(seekValue.getAllValues().get(1)).isEqualTo(startPosition);
    assertThat(limitValue.getAllValues().get(1)).isEqualTo(startPosition + 1);
  }

  @Test
  public void lazyMetadataFetch_whenFastFailFalse_usesFallback() throws IOException {
    // Setup with fastFailOnNotFound = false and null itemInfo
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();

    // Create channel directly to pass null itemInfo
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null, // itemInfo
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Verify storage.get was NOT called during construction
    verify(mockedStorage, times(0)).get(any(com.google.cloud.storage.BlobId.class));

    // Mock storage.get for the fallback/lazy fetch
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("text/plain");
    when(mockedStorage.get(any(com.google.cloud.storage.BlobId.class), any())).thenReturn(mockBlob);

    // Perform a read, which should trigger metadata fetch (fallback since FakeReadChannel has no
    // getObject)
    readChannel.read(ByteBuffer.allocate(1));

    // Verify storage.get WAS called now
    verify(mockedStorage, times(1)).get(any(com.google.cloud.storage.BlobId.class), any());
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
  }

  @Test
  public void lazyMetadataFetch_viaReflection_success() throws Exception {
    // Setup with fastFailOnNotFound = false and null itemInfo
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();

    // Create a mock BlobInfo to be returned by reflection
    com.google.cloud.storage.BlobInfo mockBlobInfo = mock(com.google.cloud.storage.BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(12345L);

    // Create our fake channel that supports reflection
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(CONTENT, mockBlobInfo);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);

    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null, // itemInfo
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Verify storage.get was NOT called during construction
    verify(mockedStorage, times(0)).get(any(com.google.cloud.storage.BlobId.class));

    // Perform a read, which should trigger metadata fetch via reflection
    ByteBuffer buffer = ByteBuffer.allocate(10);
    readChannel.read(buffer);

    // Verify storage.get was NOT called (because reflection succeeded)
    verify(mockedStorage, times(0)).get(any(com.google.cloud.storage.BlobId.class), any());

    // Verify size is correct
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
  }

  @Test
  public void size_whenFastFailFalse_triggersMetadataFetch() throws IOException {
    // Setup with fastFailOnNotFound = false and null itemInfo
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();

    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null, // itemInfo
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Verify size is initially unknown (MAX_VALUE) internally, but size() triggers fetch
    // Mock storage.get for the lazy fetch
    com.google.cloud.storage.Blob mockBlob = mock(com.google.cloud.storage.Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("text/plain");
    when(mockedStorage.get(any(com.google.cloud.storage.BlobId.class), any())).thenReturn(mockBlob);

    // Call size()
    long size = readChannel.size();

    // Verify fetch happened and size is correct
    verify(mockedStorage, times(1)).get(any(com.google.cloud.storage.BlobId.class), any());
    assertThat(size).isEqualTo(OBJECT_SIZE);
  }

  @Test
  public void testChunkedRead_whenObjectSizeUnknown_doesNotTruncateSize() throws IOException {
    // fastFailOnNotFound = false implies objectSize is initially Long.MAX_VALUE
    // Use AUTO_RANDOM to trigger chunked reads
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setFadvise(Fadvise.AUTO_RANDOM)
            .setBlockSize(10) // Small block size
            .build();

    // Content larger than block size
    ByteString content = ByteString.copyFromUtf8("12345678901234567890"); // 20 bytes
    com.google.cloud.storage.BlobInfo mockBlobInfo = mock(com.google.cloud.storage.BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(20L);
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(content, mockBlobInfo);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);

    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null, // itemInfo is null, so objectSize will be MAX_VALUE
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Read first 10 bytes (one block)
    ByteBuffer buffer = ByteBuffer.allocate(10);
    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(10);
    // objectSize should NOT be updated to 10.
    // Since objectSize is still MAX_VALUE (or 20 if fetched), calling size() triggers
    // fetchMetadata() which returns 20.
    // If it was incorrectly updated to 10, size() would return 10.
    assertThat(readChannel.size()).isEqualTo(20L);

    // Read next 10 bytes
    buffer.clear();
    bytesRead = readChannel.read(buffer);
    assertThat(bytesRead).isEqualTo(10);
  }

  @Test
  public void testLazyMetadataFetch_emptyObject_returnsEofCleanly() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setGzipEncodingSupportEnabled(true)
            .build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockBlob.getContentEncoding()).thenReturn(null);
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), org.mockito.Mockito.<Storage.BlobGetOption>any()))
        .thenReturn(mockBlob);
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(ByteString.EMPTY, mockBlob);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());
    ByteBuffer buffer = ByteBuffer.allocate(10);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(-1);
    assertThat(readChannel.read(buffer)).isEqualTo(-1);
    assertThat(readChannel.size()).isEqualTo(0L);
  }

  @Test
  public void testRead_whenLazyInitFails_closesOrphanedChannel() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        GoogleCloudStorageReadOptions.builder().setFastFailOnNotFoundEnabled(false).build();
    Storage mockStorage = mock(Storage.class);
    ReadChannel mockReadChannel = mock(ReadChannel.class);
    when(mockStorage.reader(any(), any())).thenReturn(mockReadChannel);
    when(mockReadChannel.isOpen()).thenReturn(true);
    when(mockReadChannel.read(any(ByteBuffer.class)))
        .thenThrow(new IOException("Simulated Connection Error"));
    GoogleCloudStorageClientReadChannel channel =
        new GoogleCloudStorageClientReadChannel(
            mockStorage,
            RESOURCE_ID,
            null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    IOException thrown =
        assertThrows(IOException.class, () -> channel.read(ByteBuffer.allocate(10)));

    assertThat(thrown).hasMessageThat().contains("Error reading");
    assertThat(thrown).hasCauseThat().hasMessageThat().contains("Simulated Connection Error");
    verify(mockReadChannel, times(1)).close();
  }

  @Test
  public void testLazyMetadataFetch_normalForwardRead_fetchesMetadataMidFlight() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(1L);
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(CONTENT, mockBlobInfo);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Read from the beginning (offset 0)
    int readBytes = 100;
    ByteBuffer buffer = ByteBuffer.allocate(readBytes);
    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(readBytes);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);

    buffer.flip();
    byte[] expectedContent = CONTENT.substring(0, readBytes).toByteArray();
    assertThat(buffer.array()).isEqualTo(expectedContent);
  }

  @Test
  public void testLazyMetadataFetch_gzipEncoded_recoversFromBadGuess() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setGzipEncodingSupportEnabled(true)
            .build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("gzip");
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), org.mockito.Mockito.<Storage.BlobGetOption>any()))
        .thenReturn(mockBlob);
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(CONTENT, mockBlob);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Seek to a random offset (simulating a bad guess before GZIP is discovered)
    readChannel.position(100);
    ByteBuffer buffer = ByteBuffer.allocate(10);
    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(readChannel.size()).isEqualTo(-1L);
  }

  @Test
  public void testLazyMetadataFetch_seekPastEof_throwsEofException() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn(10L);
    when(mockBlob.getContentEncoding()).thenReturn(null);
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), org.mockito.Mockito.<Storage.BlobGetOption>any()))
        .thenReturn(mockBlob);
    MockStorageReadChannel fakeChannel =
        new MockStorageReadChannel(ByteString.copyFromUtf8("0123456789"), mockBlob);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    // Seek to position 15 (which is > objectSize 10)
    // Because fast fail is disabled, the connector doesn't know this is out of bounds yet.
    readChannel.position(15);
    ByteBuffer buffer = ByteBuffer.allocate(10);

    // Once read() is called, the lazy fetch retrieves the actual size (10L).
    // validateEndOfFile will realize position (15) > objectSize (10) and throw an EOFException.
    EOFException thrown = assertThrows(EOFException.class, () -> readChannel.read(buffer));

    assertThat(thrown)
        .hasMessageThat()
        .contains("Invalid seek offset: position value (15) must be between 0 and 10");
    // Metadata is known now, a retry at the same position fails the same way.
    assertThrows(EOFException.class, () -> readChannel.read(buffer));

    assertThat(readChannel.size()).isEqualTo(10L);

    readChannel.position(2);
    ByteBuffer content = ByteBuffer.allocate(3);
    assertThat(readChannel.read(content)).isEqualTo(3);
    assertThat(new String(content.array(), StandardCharsets.UTF_8)).isEqualTo("234");
  }

  @Test
  public void read_lazyMetadata_firstReadAtObjectEnd_returnsMinusOne() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    readChannel = newLazyMetadataChannel(readOptions);

    readChannel.position(OBJECT_SIZE);

    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(-1);
    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(-1);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
  }

  @Test
  public void read_lazyMetadata_footerReadAfterReadAtObjectEnd_returnsFooterBytes()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    readChannel = newLazyMetadataChannel(readOptions);
    readChannel.position(OBJECT_SIZE);
    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(-1);

    int position = OBJECT_SIZE - 8;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(8);
    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(8);
    verifyContent(buffer, position, 8);
  }

  @Test
  public void read_gzipEncoded_readAtEndOfStream_returnsMinusOne() throws Exception {
    ByteString content = ByteString.copyFromUtf8("0123456789");
    fakeReadChannel =
        spy(
            new FakeReadChannel(
                content, ImmutableList.of(REQUEST_TYPE.READ_CHUNK, REQUEST_TYPE.NEGATIVE_READ)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    GoogleCloudStorageItemInfo gzipItemInfo =
        GoogleCloudStorageItemInfo.createObject(
            RESOURCE_ID,
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ content.size(),
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "gzip",
            /* metadata= */ null,
            /* contentGeneration= */ 1,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);
    readChannel =
        getJavaStorageChannel(
            gzipItemInfo,
            DEFAULT_READ_OPTION.toBuilder().setGzipEncodingSupportEnabled(true).build());

    assertThat(readChannel.read(ByteBuffer.allocate(content.size()))).isEqualTo(content.size());

    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(-1);
    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(-1);
  }

  @Test
  public void read_lazyMetadata_gzipEncodedFromStart_reopensWholeObject() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setGzipEncodingSupportEnabled(true)
            .build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("gzip");
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), any())).thenReturn(mockBlob);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    ByteBuffer buffer = ByteBuffer.allocate(100);
    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(100);
    verifyContent(buffer, 0, 100);
    verify(mockedStorage, times(2)).reader(any(), any());
    verify(fakeReadChannel).limit(Long.MAX_VALUE);
  }

  @Test
  public void read_lazyMetadata_randomReadNearObjectEnd_cachesFooter() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    readChannel = newLazyMetadataChannel(readOptions);

    int position = OBJECT_SIZE - 100;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(10);
    assertThat(readChannel.read(buffer)).isEqualTo(10);
    verifyContent(buffer, position, 10);

    int footerPosition = OBJECT_SIZE - 8;
    readChannel.position(footerPosition);
    ByteBuffer footer = ByteBuffer.allocate(8);
    assertThat(readChannel.read(footer)).isEqualTo(8);
    verifyContent(footer, footerPosition, 8);
    verify(mockedStorage, times(1)).reader(any(), any());
  }

  @Test
  public void read_lazyMetadata_pastObjectEndAfterSizeFetched_throwsEofException()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setFadvise(Fadvise.AUTO)
            .build();
    readChannel = newLazyMetadataChannel(readOptions);
    readChannel.position(OBJECT_SIZE + 1);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);

    assertThrows(EOFException.class, () -> readChannel.read(ByteBuffer.allocate(10)));
    verify(mockedStorage, times(0)).reader(any(), any());
  }

  @Test
  public void read_knownSize_randomReadOnObjectSmallerThanRangeRequest_cachesFooter()
      throws Exception {
    int objectSize = CHUNK_SIZE / 2;
    GoogleCloudStorageItemInfo itemInfo =
        GoogleCloudStorageItemInfo.createObject(
            RESOURCE_ID,
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ objectSize,
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "text",
            /* metadata= */ null,
            /* contentGeneration= */ 1,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);
    readChannel = getJavaStorageChannel(itemInfo, DEFAULT_READ_OPTION);

    int position = objectSize - 8;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(8);
    assertThat(readChannel.read(buffer)).isEqualTo(8);
    verifyContent(buffer, position, 8);
    verify(fakeReadChannel).seek(0);
    verify(fakeReadChannel).limit(objectSize);

    readChannel.position(100);
    ByteBuffer cached = ByteBuffer.allocate(8);
    assertThat(readChannel.read(cached)).isEqualTo(8);
    verifyContent(cached, 100, 8);
    verify(mockedStorage, times(1)).reader(any(), any());
  }

  @Test
  public void read_gzipEncodedItemInfo_overridesRandomAccessPattern() throws Exception {
    GoogleCloudStorageItemInfo gzipItemInfo =
        GoogleCloudStorageItemInfo.createObject(
            RESOURCE_ID,
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ OBJECT_SIZE,
            /* contentType= */ "text/plain",
            /* contentEncoding= */ "gzip",
            /* metadata= */ null,
            /* contentGeneration= */ 1,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);
    readChannel =
        getJavaStorageChannel(
            gzipItemInfo,
            DEFAULT_READ_OPTION.toBuilder().setGzipEncodingSupportEnabled(true).build());

    assertThat(readChannel.read(ByteBuffer.allocate(10))).isEqualTo(10);

    assertThat(readChannel.randomAccessStatus()).isFalse();
  }

  // A fake ReadChannel that mimics StorageReadChannel by having a getObject method
  // and a class name ending in "StorageReadChannel"
  private static class MockStorageReadChannel extends FakeReadChannel {
    private final com.google.api.core.ApiFuture<com.google.cloud.storage.BlobInfo> blobInfoFuture;

    public MockStorageReadChannel(ByteString content, com.google.cloud.storage.BlobInfo blobInfo) {
      this(content, com.google.api.core.ApiFutures.immediateFuture(blobInfo));
    }

    public MockStorageReadChannel(
        ByteString content,
        com.google.api.core.ApiFuture<com.google.cloud.storage.BlobInfo> blobInfoFuture) {
      super(content);
      this.blobInfoFuture = blobInfoFuture;
    }

    public com.google.api.core.ApiFuture<com.google.cloud.storage.BlobInfo> getObject() {
      return blobInfoFuture;
    }
  }

  @Test
  public void read_lazyMetadata_metadataPublishedAfterFirstBytes_doesNotFetchMetadata()
      throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(1L);
    // java-storage completes the metadata future shortly after handing out the first bytes.
    SettableApiFuture<BlobInfo> blobInfoFuture = SettableApiFuture.create();
    when(mockedStorage.reader(any(), any()))
        .thenReturn(new MockStorageReadChannel(CONTENT, blobInfoFuture));
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());
    Thread publisher =
        new Thread(
            () -> {
              Uninterruptibles.sleepUninterruptibly(Duration.ofMillis(200));
              blobInfoFuture.set(mockBlobInfo);
            });
    publisher.start();

    ByteBuffer buffer = ByteBuffer.allocate(100);
    int bytesRead = readChannel.read(buffer);
    publisher.join();

    assertThat(bytesRead).isEqualTo(100);
    verifyContent(buffer, 0, 100);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
    verify(mockedStorage, times(0)).get(any(BlobId.class), any());
  }

  @Test
  public void readBeyondChannelLength() throws IOException {
    // Queue READ_CHUNK for the first read, then MORE_THAN_CHANNEL_LENGTH for the second read
    // so it overshoots the channel limit.
    fakeReadChannel =
        spy(
            new FakeReadChannel(
                CONTENT,
                ImmutableList.of(REQUEST_TYPE.READ_CHUNK, REQUEST_TYPE.MORE_THAN_CHANNEL_LENGTH)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);

    // Enforce a chunk size so that contentChannelEnd is smaller than the full object size
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setMinRangeRequestSize(10).build();

    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, readOptions);

    readChannel.position(0);

    // 1. First read of 5 bytes. This will open the channel with limit = max(5, 10) = 10.
    ByteBuffer buffer1 = ByteBuffer.allocate(5);
    int bytesRead1 = readChannel.read(buffer1);
    assertThat(bytesRead1).isEqualTo(5);

    // 2. Second read of 10 bytes. The channel limit is still 10.
    // The FakeReadChannel will return 10 - 5 + 1 = 6 bytes, so currentPosition becomes 11.
    // Since 11 > 10, it will hit the overshoot block in GoogleCloudStorageClientReadChannel.
    ByteBuffer buffer2 = ByteBuffer.allocate(10);
    int bytesRead2 = readChannel.read(buffer2);

    assertThat(bytesRead2).isEqualTo(10);
    assertThat(readChannel.position()).isEqualTo(15);
  }

  @Test
  public void readBeyondObjectSize() throws IOException {
    fakeReadChannel =
        spy(new FakeReadChannel(CONTENT, ImmutableList.of(REQUEST_TYPE.MORE_THAN_OBJECT_SIZE)));
    when(mockedStorage.reader(any(), any())).thenReturn(fakeReadChannel);
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, DEFAULT_READ_OPTION);

    int startPosition = 0;
    readChannel.position(startPosition);
    IOException e =
        assertThrows(IOException.class, () -> readChannel.read(ByteBuffer.allocate(CHUNK_SIZE)));

    assertThat(e).hasCauseThat().hasMessageThat().contains("Received data beyond the object size;");
  }

  @Test
  public void read_readExactLazyMetadata_rangeShorterThanPrefetchShift_readsExactRange()
      throws Exception {
    assertLazyReadExactServedBySingleRequest(2 * CHUNK_SIZE, 100);
    verify(fakeReadChannel, times(0)).close();
  }

  @Test
  public void read_readExactLazyMetadata_rangeEqualToPrefetchShift_usesSingleRequest()
      throws Exception {
    assertLazyReadExactServedBySingleRequest(2 * CHUNK_SIZE, CHUNK_SIZE / 2);
    verify(fakeReadChannel, times(0)).close();
  }

  @Test
  public void read_readExactLazyMetadata_rangeLongerThanPrefetchShift_usesSingleRequest()
      throws Exception {
    assertLazyReadExactServedBySingleRequest(2 * CHUNK_SIZE, 768);
    verify(fakeReadChannel, times(0)).close();
  }

  @Test
  public void read_readExactLazyMetadata_rangeEndingAtObjectEnd_servedFromCachedFooter()
      throws Exception {
    assertLazyReadExactServedBySingleRequest(OBJECT_SIZE - 100, 100);
    verify(fakeReadChannel, times(1)).close();

    int cachedPosition = OBJECT_SIZE - 50;
    int cachedLength = 50;
    readChannel.position(cachedPosition);
    ByteBuffer buffer = ByteBuffer.allocate(cachedLength);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(cachedLength);
    verifyContent(buffer, cachedPosition, cachedLength);
    verify(mockedStorage, times(1)).reader(any(), any());
    verify(fakeReadChannel, times(1)).close();
  }

  @Test
  public void read_readExactLazyMetadata_reflectionPath_doesNotCallStorageGet() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setReadExactRequestedBytesEnabled(true)
            .setFadvise(Fadvise.RANDOM)
            .setMinRangeRequestSize(CHUNK_SIZE)
            .build();
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(1L);
    MockStorageReadChannel fakeChannel = new MockStorageReadChannel(CONTENT, mockBlobInfo);
    when(mockedStorage.reader(any(), any())).thenReturn(fakeChannel);

    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    int position = 2 * CHUNK_SIZE;
    int length = 100;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(length);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(length);
    verifyContent(buffer, position, length);
    assertThat(readChannel.position()).isEqualTo(position + length);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
    verify(mockedStorage, times(1)).reader(any(), any());
    verify(mockedStorage, times(0)).get(any(BlobId.class), any());
  }

  @Test
  public void read_lazyMetadataWithoutReadExact_keepsFooterPrefetchGuess() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setReadExactRequestedBytesEnabled(false)
            .setFadvise(Fadvise.RANDOM)
            .setMinRangeRequestSize(CHUNK_SIZE)
            .build();
    readChannel = newLazyMetadataChannel(readOptions);

    int position = 2 * CHUNK_SIZE;
    int length = 100;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(length);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(length);
    verifyContent(buffer, position, length);
    verify(mockedStorage, times(1)).reader(any(), any());
    long expectedStart = position - CHUNK_SIZE / 2;
    verify(fakeReadChannel).seek(expectedStart);
    verify(fakeReadChannel).limit(expectedStart + CHUNK_SIZE);
  }

  @Test
  public void read_readExactKnownSize_footerRegionIsNotExpanded() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(true)
            .setReadExactRequestedBytesEnabled(true)
            .setFadvise(Fadvise.RANDOM)
            .setMinRangeRequestSize(CHUNK_SIZE)
            .build();
    readChannel = getJavaStorageChannel(DEFAULT_ITEM_INFO, readOptions);

    int position = OBJECT_SIZE - 100;
    int length = 50;
    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(length);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(length);
    verifyContent(buffer, position, length);
    verify(mockedStorage, times(1)).reader(any(), any());
    verify(fakeReadChannel).seek(position);
    verify(fakeReadChannel).limit(position + length);
    verify(fakeReadChannel, times(0)).close();
  }

  @Test
  public void getGeneration_fastFailDisabled_returnsUnknownUntilSize() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("text/plain");
    when(mockBlob.getGeneration()).thenReturn(7L);
    when(mockedStorage.get(any(BlobId.class), any())).thenReturn(mockBlob);
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    assertThat(readChannel.getGeneration()).isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
    assertThat(readChannel.getGeneration()).isEqualTo(7L);
  }

  @Test
  public void getGeneration_fastFailDisabled_returnsGenerationAfterRead() throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(9L);
    when(mockedStorage.reader(any(), any()))
        .thenReturn(new MockStorageReadChannel(CONTENT, mockBlobInfo));
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            RESOURCE_ID,
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    assertThat(readChannel.getGeneration()).isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);

    ByteBuffer buffer = ByteBuffer.allocate(10);
    assertThat(readChannel.read(buffer)).isEqualTo(10);
    assertThat(readChannel.getGeneration()).isEqualTo(9L);
    verify(mockedStorage, times(0)).get(any(BlobId.class), any());
  }

  @Test
  public void read_fastFailDisabledWithPinnedGeneration_readsPinnedBlobWithoutMetadataGet()
      throws Exception {
    long generation = 5L;
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder().setFastFailOnNotFoundEnabled(false).build();
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlobInfo.getContentEncoding()).thenReturn("text/plain");
    when(mockBlobInfo.getGeneration()).thenReturn(generation);
    when(mockedStorage.reader(any(), any()))
        .thenReturn(new MockStorageReadChannel(CONTENT, mockBlobInfo));
    readChannel =
        new GoogleCloudStorageClientReadChannel(
            mockedStorage,
            new StorageResourceId(V1_BUCKET_NAME, OBJECT_NAME, generation),
            /* itemInfo= */ null,
            readOptions,
            GrpcErrorTypeExtractor.INSTANCE,
            GoogleCloudStorageOptions.DEFAULT.toBuilder().build());

    assertThat(readChannel.getGeneration()).isEqualTo(generation);

    ByteBuffer buffer = ByteBuffer.allocate(10);
    assertThat(readChannel.read(buffer)).isEqualTo(10);
    verifyContent(buffer, 0, 10);

    ArgumentCaptor<BlobId> blobIdCaptor = ArgumentCaptor.forClass(BlobId.class);
    ArgumentCaptor<BlobSourceOption> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption.class);
    verify(mockedStorage).reader(blobIdCaptor.capture(), optionsCaptor.capture());
    assertThat(blobIdCaptor.getValue())
        .isEqualTo(BlobId.of(V1_BUCKET_NAME, OBJECT_NAME, generation));
    assertThat(optionsCaptor.getAllValues()).contains(BlobSourceOption.generationMatch(generation));
    verify(mockedStorage, times(0)).get(any(BlobId.class), any());
  }

  private void assertLazyReadExactServedBySingleRequest(int position, int length) throws Exception {
    GoogleCloudStorageReadOptions readOptions =
        DEFAULT_READ_OPTION.toBuilder()
            .setFastFailOnNotFoundEnabled(false)
            .setReadExactRequestedBytesEnabled(true)
            .setFadvise(Fadvise.RANDOM)
            .setMinRangeRequestSize(CHUNK_SIZE)
            .build();
    readChannel = newLazyMetadataChannel(readOptions);

    readChannel.position(position);
    ByteBuffer buffer = ByteBuffer.allocate(length);

    int bytesRead = readChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(length);
    verifyContent(buffer, position, length);
    assertThat(readChannel.position()).isEqualTo(position + length);
    assertThat(readChannel.size()).isEqualTo(OBJECT_SIZE);
    verify(mockedStorage, times(1)).reader(any(), any());
    verify(mockedStorage, times(1)).get(any(BlobId.class), any());
    verify(fakeReadChannel).seek(position);
    verify(fakeReadChannel).limit((long) position + length);
  }

  private GoogleCloudStorageClientReadChannel newLazyMetadataChannel(
      GoogleCloudStorageReadOptions readOptions) throws IOException {
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getSize()).thenReturn((long) OBJECT_SIZE);
    when(mockBlob.getContentEncoding()).thenReturn("text/plain");
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockedStorage.get(any(BlobId.class), any())).thenReturn(mockBlob);
    return new GoogleCloudStorageClientReadChannel(
        mockedStorage,
        RESOURCE_ID,
        /* itemInfo= */ null,
        readOptions,
        GrpcErrorTypeExtractor.INSTANCE,
        GoogleCloudStorageOptions.DEFAULT.toBuilder().build());
  }

  private void verifyContent(ByteBuffer buffer, int startPosition, int length) {
    assertThat(buffer.position()).isEqualTo(length);
    assertByteArrayEquals(
        buffer.array(), CONTENT.substring(startPosition, (startPosition + length)).toByteArray());
  }

  private GoogleCloudStorageClientReadChannel getJavaStorageChannel(
      GoogleCloudStorageItemInfo itemInfo, GoogleCloudStorageReadOptions readOptions)
      throws IOException {
    GoogleCloudStorageItemInfo objectInfo = itemInfo;
    if (itemInfo == null) {
      objectInfo = DEFAULT_ITEM_INFO;
    }
    return new GoogleCloudStorageClientReadChannel(
        mockedStorage,
        objectInfo.getResourceId(),
        objectInfo,
        readOptions,
        GrpcErrorTypeExtractor.INSTANCE,
        GoogleCloudStorageOptions.DEFAULT.toBuilder().build());
  }
}
