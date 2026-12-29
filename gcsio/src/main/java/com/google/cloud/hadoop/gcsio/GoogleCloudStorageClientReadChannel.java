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

import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageExceptions.createFileNotFoundException;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.nullToEmpty;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.cloud.ReadChannel;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions.Fadvise;
import com.google.cloud.hadoop.util.ErrorTypeExtractor;
import com.google.cloud.hadoop.util.GoogleCloudStorageEventBus;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.StorageException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.GoogleLogger;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

/** Provides seekable read access to GCS via java-storage library. */
@VisibleForTesting
class GoogleCloudStorageClientReadChannel implements GenerationPinnedSeekableByteChannel {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final String GZIP_ENCODING = "gzip";
  private static final String OTEL_DECORATED_READ_CHANNEL = "OtelDecoratedReadChannel";
  private static final String STORAGE_READ_CHANNEL = "StorageReadChannel";
  private static final String GRPC_BLOB_READ_CHANNEL = "GrpcBlobReadChannel";
  // How long to wait for the read channel to publish the object metadata after it returned data.
  private static final long METADATA_WAIT_TIMEOUT_SECONDS = 1;

  private StorageResourceId resourceId;
  private final GoogleCloudStorageReadOptions readOptions;
  private final GoogleCloudStorageOptions storageOptions;
  private final Storage storage;
  // The size of this object generation, in bytes.
  private long objectSize = -1;
  private boolean metadataInitialized = false;
  private final ErrorTypeExtractor errorExtractor;
  private ContentReadChannel contentReadChannel;
  private boolean gzipEncoded = false;
  private boolean open = true;

  // Current position in this channel, it could be different from contentChannelCurrentPosition if
  // position(long) method calls were made without calls to read(ByteBuffer) method.
  private long currentPosition = 0;

  public GoogleCloudStorageClientReadChannel(
      Storage storage,
      StorageResourceId resourceId,
      @Nullable GoogleCloudStorageItemInfo itemInfo,
      GoogleCloudStorageReadOptions readOptions,
      ErrorTypeExtractor errorExtractor,
      GoogleCloudStorageOptions storageOptions)
      throws IOException {
    this.storage = storage;
    this.errorExtractor = errorExtractor;
    this.resourceId = resourceId;
    this.readOptions = readOptions;
    this.storageOptions = storageOptions;
    this.contentReadChannel = new ContentReadChannel(readOptions, resourceId);
    if (itemInfo != null) {
      validate(itemInfo);
      initMetadata(
          itemInfo.getContentEncoding(), itemInfo.getSize(), itemInfo.getContentGeneration());
    } else {
      if (readOptions.isFastFailOnNotFoundEnabled()) {
        fetchMetadata();
      }
    }
  }

  private void fetchMetadata() throws IOException {
    try {
      BlobId blobId =
          BlobId.of(
              resourceId.getBucketName(),
              resourceId.getObjectName(),
              resourceId.hasGenerationId() ? resourceId.getGenerationId() : null);
      Blob blob =
          storage.get(
              blobId,
              Storage.BlobGetOption.fields(
                  Storage.BlobField.CONTENT_ENCODING,
                  Storage.BlobField.SIZE,
                  Storage.BlobField.GENERATION));
      if (blob == null) {
        throw new FileNotFoundException(String.format("Item not found: %s", resourceId));
      }
      initMetadata(blob.getContentEncoding(), blob.getSize(), blob.getGeneration());
    } catch (StorageException e) {
      throw new IOException("Failed to fetch metadata for " + resourceId, e);
    }
  }

  protected void initMetadata(@Nullable String encoding, long sizeFromMetadata, long generation)
      throws IOException {
    checkState(!metadataInitialized, "Metadata already initialized");
    gzipEncoded = nullToEmpty(encoding).contains(GZIP_ENCODING);
    if (gzipEncoded && !readOptions.isGzipEncodingSupportEnabled()) {
      GoogleCloudStorageEventBus.postOnException();
      throw new IOException(
          "Cannot read GZIP encoded files - content encoding support is disabled.");
    }
    objectSize = gzipEncoded ? -1 : sizeFromMetadata;
    if (gzipEncoded) {
      contentReadChannel.fileAccessManager.overrideAccessPattern(false);
    }
    if (!resourceId.hasGenerationId()) {
      resourceId =
          new StorageResourceId(resourceId.getBucketName(), resourceId.getObjectName(), generation);
    } else {
      checkState(
          resourceId.getGenerationId() == generation,
          "Provided generation (%s) should be equal to fetched generation (%s) for '%s'",
          resourceId.getGenerationId(),
          generation,
          resourceId);
    }
    metadataInitialized = true;
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    throwIfNotOpen();

    // Don't try to read if the buffer has no space.
    if (dst.remaining() == 0) {
      return 0;
    }
    logger.atFiner().log(
        "Reading %d bytes at %d position from '%s'", dst.remaining(), currentPosition, resourceId);
    if (objectSize >= 0 && currentPosition > objectSize) {
      GoogleCloudStorageEventBus.postOnException();
      throw new EOFException(
          String.format(
              "Invalid seek offset: position value (%d) must be between 0 and %d for '%s'",
              currentPosition, objectSize, resourceId));
    }
    if (currentPosition == objectSize) {
      return -1;
    }
    return contentReadChannel.readContent(dst);
  }

  @Override
  public int write(ByteBuffer src) throws IOException {
    throw new UnsupportedOperationException("Cannot mutate read-only channel");
  }

  @Override
  public long position() throws IOException {
    return currentPosition;
  }

  /**
   * Sets this channel's position.
   *
   * <p>This method will throw an exception if {@code newPosition} is greater than object size,
   * which contradicts {@link SeekableByteChannel#position(long) SeekableByteChannel} contract.
   * TODO(user): decide if this needs to be fixed.
   *
   * @param newPosition the new position, counting the number of bytes from the beginning.
   * @return this channel instance
   * @throws FileNotFoundException if the underlying object does not exist.
   * @throws IOException on IO error
   */
  @Override
  public SeekableByteChannel position(long newPosition) throws IOException {
    throwIfNotOpen();

    if (newPosition == currentPosition) {
      return this;
    }

    validatePosition(newPosition);
    logger.atFiner().log(
        "Seek from %s to %s position for '%s'", currentPosition, newPosition, resourceId);
    currentPosition = newPosition;
    return this;
  }

  @Override
  public long size() throws IOException {
    throwIfNotOpen();
    if (!metadataInitialized) {
      fetchMetadata();
    }
    return objectSize;
  }

  @Override
  public long getGeneration() {
    return resourceId.getGenerationId();
  }

  @Override
  public SeekableByteChannel truncate(long size) throws IOException {
    GoogleCloudStorageEventBus.postOnException();
    throw new UnsupportedOperationException("Cannot mutate read-only channel");
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public void close() throws IOException {
    if (open) {
      try {
        logger.atFiner().log("Closing channel for '%s'", resourceId);
        contentReadChannel.closeContentChannel();
      } catch (Exception e) {
        GoogleCloudStorageEventBus.postOnException();
        throw new IOException(
            String.format("Exception occurred while closing channel '%s'", resourceId), e);
      } finally {
        contentReadChannel = null;
        open = false;
      }
    }
  }

  /**
   * This class own the responsibility of opening up contentChannel. It also implements the Fadvise,
   * which helps in deciding the boundaries of content channel being opened and also caching the
   * footer of an object.
   */
  private class ContentReadChannel {

    // Size of buffer to allocate for skipping bytes in-place when performing in-place seeks.
    private static final int SKIP_BUFFER_SIZE = 8192;

    // This is the actual current position in `contentChannel` from where read can happen.
    // This remains unchanged of position(long) method call.
    private long contentChannelCurrentPosition = -1;
    private long contentChannelEnd = -1;
    // Prefetched footer content.
    private byte[] footerContent;
    // Used as scratch space when reading bytes just to discard them when trying to perform small
    // in-place seeks.
    private byte[] skipBuffer = null;
    private ReadableByteChannel byteChannel = null;
    private final FileAccessPatternManager fileAccessManager;

    public ContentReadChannel(
        GoogleCloudStorageReadOptions readOptions, StorageResourceId resourceId) {
      this.fileAccessManager = new FileAccessPatternManager(resourceId, readOptions);
    }

    private BlobId getBlobId() {
      Long generationId =
          resourceId.getGenerationId() == StorageResourceId.UNKNOWN_GENERATION_ID
              ? null
              : resourceId.getGenerationId();
      return BlobId.of(resourceId.getBucketName(), resourceId.getObjectName(), generationId);
    }

    public int readContent(ByteBuffer dst) throws IOException {

      performPendingSeeks();

      checkState(
          contentChannelCurrentPosition == currentPosition || byteChannel == null,
          "contentChannelCurrentPosition (%s) should be equal to currentPosition (%s) after lazy seek, if channel is open",
          contentChannelCurrentPosition,
          currentPosition);

      int totalBytesRead = 0;
      // We read from a streaming source. We may not get all the bytes we asked for
      // in the first read. Therefore, loop till we either read the required number of
      // bytes or we reach end-of-stream.
      while (dst.hasRemaining()) {

        int remainingBeforeRead = dst.remaining();
        try {
          if (byteChannel == null) {
            byteChannel = openByteChannel(dst.remaining());
            // We adjust the start index of content channel in following cases
            // 1. request range is in footer boundaries --> request the whole footer
            // 2. requested content is gzip encoded -> request always from start of file.
            // Case(1) is handled with reading and caching the extra read bytes, for all other cases
            // we need to skip all the unrequested bytes before start reading from current position.
            if (currentPosition > contentChannelCurrentPosition) {
              skipInPlace();
            }
            // making sure that currentPosition is in alignment with currentReadPosition before
            // actual read starts to avoid read discrepancies.
            checkState(
                contentChannelCurrentPosition == currentPosition,
                "position of read offset isn't in alignment with channel's read offset");
          }
          int bytesRead = byteChannel.read(dst);

          /*
          As we are using the zero copy implementation of byteChannel, it can return even zero bytes,
          while reading,
          we should not treat it as an error scenario anymore.
          */
          if (bytesRead == 0) {
            logger.atFiner().log(
                "Read %d from storage-client's byte channel at position: %d with channel ending at: %d for resourceId: %s of size: %d",
                bytesRead, currentPosition, contentChannelEnd, resourceId, objectSize);
          }

          ensureMetadataInitialized(byteChannel);

          if (bytesRead < 0) {
            // Because we don't know decompressed object size for gzip-encoded objects,
            // assume that this is an object end.
            if (gzipEncoded) {
              objectSize = currentPosition;
              contentChannelEnd = currentPosition;
            }

            if (currentPosition < contentChannelEnd && currentPosition < objectSize) {
              GoogleCloudStorageEventBus.postOnException();
              throw new IOException(
                  String.format(
                      "Received end of stream result before all requestedBytes were received; "
                          + "at offset: %d where as stream was supposed to end at: %d for resource: "
                          + "%s of size: %d",
                      currentPosition, contentChannelEnd, resourceId, objectSize));
            }
            // If we have reached an end of a contentChannel but not an end of an object.
            // then close contentChannel and continue reading an object if necessary.
            if (contentChannelEnd != objectSize && currentPosition == contentChannelEnd) {
              closeContentChannel();
              continue;
            }
            if (totalBytesRead == 0) {
              return -1;
            }
            break;
          }
          totalBytesRead += bytesRead;
          currentPosition += bytesRead;
          contentChannelCurrentPosition += bytesRead;
          checkState(
              contentChannelCurrentPosition == currentPosition,
              "contentChannelPosition (%s) should be equal to currentPosition (%s)"
                  + " after successful read",
              contentChannelCurrentPosition,
              currentPosition);

          // Fail fast if the server sent data past the total object size
          if (objectSize != -1 && currentPosition > objectSize) {
            GoogleCloudStorageEventBus.postOnException();
            throw new IOException(
                String.format(
                    "Received data beyond the object size; at offset: %d "
                        + "whereas stream was supposed to end at: %d for resource: %s of size: %d",
                    currentPosition, contentChannelEnd, resourceId, objectSize));
          }

          // Handle the overshoot immediately in the successful read case
          if (contentChannelEnd >= 0
              && contentChannelEnd != objectSize
              && currentPosition > contentChannelEnd) {
            logger.atWarning().log(
                "Received data after the channel end; at offset: %d "
                    + "whereas stream was supposed to end at: %d for resource: %s of size: %d",
                currentPosition, contentChannelEnd, resourceId, objectSize);

            int overshoot = (int) (currentPosition - contentChannelEnd);
            dst.position(dst.position() - overshoot);
            currentPosition = contentChannelEnd;
            contentChannelCurrentPosition = contentChannelEnd;
            totalBytesRead -= overshoot;

            // Close the channel so the next iteration opens a cleanly aligned stream
            closeContentChannel();
          }
        } catch (Exception e) {
          GoogleCloudStorageEventBus.postOnException();
          int partialBytes = partiallyReadBytes(remainingBeforeRead, dst);
          totalBytesRead += partialBytes;
          currentPosition += partialBytes;
          contentChannelCurrentPosition += partialBytes;
          logger.atFine().log(
              "Closing contentChannel after %s exception for '%s'.", e.getMessage(), resourceId);
          closeContentChannel();
          if (byteChannel == null) {
            reset();
          }
          throw convertError(e);
        }
      }
      return totalBytesRead;
    }

    private int partiallyReadBytes(int remainingBeforeRead, ByteBuffer dst) {
      int partialReadBytes = 0;
      if (remainingBeforeRead != dst.remaining()) {
        partialReadBytes = remainingBeforeRead - dst.remaining();
      }
      return partialReadBytes;
    }

    private ReadableByteChannel openByteChannel(long bytesToRead) throws IOException {
      checkArgument(
          bytesToRead > 0, "bytesToRead should be greater than 0, but was %s", bytesToRead);
      checkState(
          byteChannel == null && contentChannelEnd < 0,
          "contentChannel and contentChannelEnd should be not initialized yet for '%s'",
          resourceId);

      if (footerContent != null && currentPosition >= objectSize - footerContent.length) {
        return serveFooterContent();
      }

      // Should be updated only if content is not served from cached footer
      fileAccessManager.updateAccessPattern(currentPosition);

      setChannelBoundaries(bytesToRead);

      logger.atFiner().log(
          "Opening lazy gRPC channel for '%s' from %d to %d",
          resourceId, contentChannelCurrentPosition, contentChannelEnd);

      ReadableByteChannel readableByteChannel =
          initializeMetadataAndValidateChannel(
              getStorageReadChannel(contentChannelCurrentPosition, contentChannelEnd), bytesToRead);

      logger.atFiner().log(
          "Storage ReadChannel opened at, contentChannelCurrentPosition: %d, contentChannelEnd: %d",
          contentChannelCurrentPosition, contentChannelEnd);

      if (contentChannelEnd == objectSize
          && contentChannelEnd > contentChannelCurrentPosition
          && (contentChannelEnd - contentChannelCurrentPosition)
              <= readOptions.getMinRangeRequestSize()) {

        if (footerContent == null) {
          cacheFooter(readableByteChannel);
        }
        return serveFooterContent();
      }
      return readableByteChannel;
    }

    private ReadableByteChannel initializeMetadataAndValidateChannel(
        ReadableByteChannel readableByteChannel, long bytesToRead) throws IOException {
      try {
        ReadableByteChannel channel =
            metadataInitialized
                ? readableByteChannel
                : initializeMetadataFromFirstByte(readableByteChannel, bytesToRead);

        if (contentChannelEnd == Long.MAX_VALUE && objectSize != -1) {
          contentChannelEnd = getRangeRequestEnd(contentChannelCurrentPosition, bytesToRead);
          logger.atFiner().log(
              "Recalculated contentChannelEnd to %d for '%s'", contentChannelEnd, resourceId);
        }

        return channel;

      } catch (IOException | RuntimeException e) {
        logger.atWarning().withCause(e).log(
            "Exception occurred during metadata initialization for '%s'. Attempting to safely close orphaned channel.",
            resourceId);
        try {
          if (readableByteChannel != null && readableByteChannel.isOpen()) {
            readableByteChannel.close();
            logger.atFine().log("Successfully closed orphaned channel for '%s'", resourceId);
          }
        } catch (IOException closeException) {
          logger.atWarning().withCause(closeException).log(
              "Failed to close orphaned channel for '%s' during cleanup", resourceId);
          e.addSuppressed(closeException);
        }
        // Directly re-throw the exception exactly as it was caught.
        // This prevents RuntimeExceptions (like NPEs) from being masked as IOExceptions!
        throw e;
      }
    }

    private ReadableByteChannel initializeMetadataFromFirstByte(
        ReadableByteChannel readableByteChannel, long bytesToRead) throws IOException {
      logger.atFine().log(
          "Metadata not initialized. Reading the first byte to get it for '%s'", resourceId);

      // A 0-byte read does not trigger the gRPC stream on a raw channel; read 1 byte and prefix it.
      ByteBuffer firstByte = ByteBuffer.allocate(1);
      int probeBytes = readableByteChannel.read(firstByte);
      // java-storage hands out the data before completing the metadata future, so wait for it
      // when the probe returned data instead of falling back to a metadata fetch.
      ensureMetadataInitialized(readableByteChannel, /* awaitMetadata= */ probeBytes > 0);

      logger.atFiner().log(
          "Metadata extracted! True objectSize is now %d for '%s'", objectSize, resourceId);

      ReadableByteChannel eofChannel = validateEndOfFile(readableByteChannel);
      if (eofChannel != null) {
        return eofChannel;
      }

      ReadableByteChannel gzipChannel = handleGzipDiscovery(readableByteChannel, bytesToRead);
      if (gzipChannel != null) {
        return gzipChannel;
      }

      if (contentChannelEnd != Long.MAX_VALUE && contentChannelEnd > objectSize) {
        contentChannelEnd = objectSize;
        logger.atFiner().log(
            "Clamped contentChannelEnd to the object size %d for '%s'", objectSize, resourceId);
      }

      firstByte.flip();
      return firstByte.hasRemaining()
          ? new PrefixedReadableByteChannel(firstByte, readableByteChannel)
          : readableByteChannel;
    }

    private ReadableByteChannel validateEndOfFile(ReadableByteChannel readableByteChannel)
        throws IOException {
      if (objectSize != -1) {
        if (currentPosition > objectSize) {
          // We just fetched the metadata and realized the user's initial seek was invalid
          // Intercept it and throw the standard Invalid Seek error.
          readableByteChannel.close();
          GoogleCloudStorageEventBus.postOnException();
          throw new EOFException(
              String.format(
                  "Invalid seek offset: position value (%d) must be between 0 and %d for '%s'",
                  currentPosition, objectSize, resourceId));
        } else if (currentPosition == objectSize) {
          // User seeked exactly to the end of the file. Return a clean EOF.
          readableByteChannel.close();
          contentChannelCurrentPosition = currentPosition;
          contentChannelEnd = currentPosition;
          return Channels.newChannel(new ByteArrayInputStream(new byte[0]));
        }
      }
      return null;
    }

    private ReadableByteChannel handleGzipDiscovery(
        ReadableByteChannel readableByteChannel, long bytesToRead) throws IOException {
      if (gzipEncoded) {
        // Reopen from start with decompression enabled once gzip encoding is discovered.
        readableByteChannel.close();
        contentChannelCurrentPosition = -1;
        contentChannelEnd = -1;
        return openByteChannel(bytesToRead);
      }
      return null;
    }

    private void ensureMetadataInitialized(ReadableByteChannel readableByteChannel)
        throws IOException {
      ensureMetadataInitialized(readableByteChannel, /* awaitMetadata= */ false);
    }

    private void ensureMetadataInitialized(
        ReadableByteChannel readableByteChannel, boolean awaitMetadata) throws IOException {
      if (metadataInitialized) {
        return;
      }

      if (!initializeMetadataFromChannel(readableByteChannel, awaitMetadata)) {
        logger.atInfo().log("Fallback to metadata fetch for '%s'", resourceId);
        fetchMetadata();
      }
    }

    private boolean initializeMetadataFromChannel(
        ReadableByteChannel readableByteChannel, boolean awaitMetadata) {
      if (!(readableByteChannel instanceof ReadChannel)) {
        return false;
      }

      try {
        ApiFuture<BlobInfo> blobInfoFuture =
            getBlobInfoFromReadChannelFunction((ReadChannel) readableByteChannel);
        if (!awaitMetadata && !blobInfoFuture.isDone()) {
          return false;
        }
        BlobInfo blobInfo = blobInfoFuture.get(METADATA_WAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (blobInfo == null) {
          return false;
        }

        objectSize = blobInfo.getSize();
        initMetadata(blobInfo.getContentEncoding(), objectSize, blobInfo.getGeneration());
        return true;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        logger.atWarning().withCause(e).log(
            "Interrupted while getting metadata from read channel for '%s'", resourceId);
        return false;
      } catch (Exception e) {
        logger.atWarning().withCause(e).log(
            "Failed to get metadata from read channel for '%s'", resourceId);
        return false;
      }
    }

    private void setChannelBoundaries(long bytesToRead) {
      contentChannelCurrentPosition = getRangeRequestStart(bytesToRead);
      contentChannelEnd = getRangeRequestEnd(contentChannelCurrentPosition, bytesToRead);
      checkState(
          contentChannelEnd >= contentChannelCurrentPosition,
          String.format(
              "Start position should be <= endPosition startPosition:%d, endPosition: %d",
              contentChannelCurrentPosition, contentChannelEnd));
    }

    private void cacheFooter(ReadableByteChannel readableByteChannel) throws IOException {
      int footerSize = toIntExact(objectSize - contentChannelCurrentPosition);
      footerContent = new byte[footerSize];
      try (InputStream footerStream = Channels.newInputStream(readableByteChannel)) {
        int totalBytesRead = 0;
        int bytesRead;
        do {
          bytesRead = footerStream.read(footerContent, totalBytesRead, footerSize - totalBytesRead);
          if (bytesRead >= 0) {
            totalBytesRead += bytesRead;
          }
        } while (bytesRead >= 0 && totalBytesRead < footerSize);
        checkState(
            bytesRead >= 0,
            "footerStream shouldn't be empty before reading the footer of size %s, totalBytesRead %s, read via last call %s, for '%s'",
            footerSize,
            totalBytesRead,
            bytesRead,
            resourceId);
        checkState(
            totalBytesRead == footerSize,
            "totalBytesRead (%s) should equal footerSize (%s) for '%s'",
            totalBytesRead,
            footerSize,
            resourceId);
      } catch (Exception e) {
        GoogleCloudStorageEventBus.postOnException();
        footerContent = null;
        throw e;
      }
      logger.atFiner().log("Prefetched %s bytes footer for '%s'", footerContent.length, resourceId);
    }

    private ReadableByteChannel serveFooterContent() {
      contentChannelCurrentPosition = currentPosition;
      contentChannelEnd = objectSize;
      int offset = toIntExact(currentPosition - (objectSize - footerContent.length));
      int length = footerContent.length - offset;
      logger.atFiner().log(
          "Opened channel (prefetched footer) from %d position for '%s'",
          currentPosition, resourceId);
      return Channels.newChannel(new ByteArrayInputStream(footerContent, offset, length));
    }

    private long getRangeRequestStart(long bytesToRead) {
      if (gzipEncoded) {
        return 0;
      }

      if (readOptions.isReadExactRequestedBytesEnabled()) {
        return currentPosition;
      }

      // Guess the start boundary if the size is unknown
      if (objectSize == -1) {
        if (readOptions.getFadvise() == Fadvise.SEQUENTIAL
            || bytesToRead >= readOptions.getMinRangeRequestSize()) {
          return currentPosition;
        }
        // Prefetch footer (bytes before 'currentPosition') lazily.
        // Max prefetch size is (minRangeRequestSize / 2) bytes.
        if (bytesToRead <= readOptions.getMinRangeRequestSize() / 2) {
          return Math.max(0, currentPosition - readOptions.getMinRangeRequestSize() / 2);
        }
        return Math.max(0, currentPosition - (readOptions.getMinRangeRequestSize() - bytesToRead));
      }

      if (readOptions.getFadvise() != Fadvise.SEQUENTIAL && isFooterRead()) {
        // Prefetch footer and adjust start position to footerStart.
        return max(0, objectSize - readOptions.getMinRangeRequestSize());
      }
      return currentPosition;
    }

    private long getRangeRequestEnd(long startPosition, long bytesToRead) {
      long effectiveSize = objectSize == -1 ? Long.MAX_VALUE : objectSize;
      // Always read gzip-encoded files till the end - they do not support range reads.
      if (gzipEncoded) {
        return effectiveSize;
      }
      long endPosition = effectiveSize;
      if (fileAccessManager.shouldAdaptToRandomAccess()) {
        // opening a channel for whole object doesn't make sense as anyhow it will not be utilized
        // for further reads.
        endPosition =
            min(
                startPosition + max(bytesToRead, readOptions.getMinRangeRequestSize()),
                effectiveSize);
      } else {
        if (readOptions.getFadvise() == Fadvise.AUTO_RANDOM) {
          endPosition = min(startPosition + readOptions.getBlockSize(), effectiveSize);
        }
      }

      if (readOptions.isReadExactRequestedBytesEnabled()) {
        endPosition = min(startPosition + bytesToRead, effectiveSize);
      }

      if (footerContent != null) {
        // If footer is cached open just till footerStart.
        // Remaining content ill be served from cached footer itself.
        endPosition = min(endPosition, effectiveSize - footerContent.length);
      }
      return endPosition;
    }

    public void closeContentChannel() {
      if (byteChannel != null) {
        logger.atFiner().log("Closing internal contentChannel for '%s'", resourceId);
        try {
          byteChannel.close();
        } catch (Exception e) {
          GoogleCloudStorageEventBus.postOnException();
          logger.atFine().withCause(e).log(
              "Got an exception on contentChannel.close() for '%s'; ignoring it.", resourceId);
        } finally {
          byteChannel = null;
          fileAccessManager.updateLastServedIndex(contentChannelCurrentPosition);
          reset();
        }
      }
    }

    private void reset() {
      checkState(byteChannel == null, "contentChannel should be null for '%s'", resourceId);
      contentChannelCurrentPosition = -1;
      contentChannelEnd = -1;
    }

    private boolean isInRangeSeek() {
      long seekDistance = currentPosition - contentChannelCurrentPosition;
      if (byteChannel != null
          && seekDistance > 0
          // for gzip encoded content always seek in place
          && (gzipEncoded || seekDistance <= readOptions.getInplaceSeekLimit())
          && currentPosition < contentChannelEnd) {
        return true;
      }
      return false;
    }

    private void skipInPlace() {
      if (skipBuffer == null) {
        skipBuffer = new byte[SKIP_BUFFER_SIZE];
      }
      long seekDistance = currentPosition - contentChannelCurrentPosition;
      while (seekDistance > 0 && byteChannel != null) {
        try {
          int bufferSize = toIntExact(min(skipBuffer.length, seekDistance));
          int bytesRead = byteChannel.read(ByteBuffer.wrap(skipBuffer, 0, bufferSize));
          if (bytesRead < 0) {
            logger.atInfo().log(
                "Somehow read %d bytes trying to skip %d bytes to seek to position %d, size: %d",
                bytesRead, seekDistance, currentPosition, objectSize);
            closeContentChannel();
          } else {
            seekDistance -= bytesRead;
            contentChannelCurrentPosition += bytesRead;
          }
        } catch (Exception e) {
          GoogleCloudStorageEventBus.postOnException();
          logger.atInfo().withCause(e).log(
              "Got an IO exception on contentChannel.read(), a lazy-seek will be pending for '%s'",
              resourceId);
          closeContentChannel();
        }
      }
      checkState(
          byteChannel == null || contentChannelCurrentPosition == currentPosition,
          "contentChannelPosition (%s) should be equal to currentPosition (%s)"
              + " after successful in-place skip",
          contentChannelCurrentPosition,
          currentPosition);
    }

    private void performPendingSeeks() {

      // Return quickly if there is no pending seek operation, i.e. position didn't change.
      if (currentPosition == contentChannelCurrentPosition && byteChannel != null) {
        return;
      }

      logger.atFiner().log(
          "Performing lazySeek from %s to %s position '%s'",
          contentChannelCurrentPosition, currentPosition, resourceId);

      if (isInRangeSeek()) {
        skipInPlace();
      } else {
        // close existing contentChannel as requested bytes can't be served from current
        // contentChannel;
        closeContentChannel();
      }
    }

    private ReadableByteChannel getStorageReadChannel(long seek, long limit) throws IOException {
      BlobId blobId = getBlobId();
      ReadChannel readChannel = storage.reader(blobId, generateReadOptions(blobId));
      try {
        readChannel.seek(seek);
        readChannel.limit(limit);
        // bypass the storage-client caching layer hence eliminates the need to maintain a copy of
        // chunk
        readChannel.setChunkSize(0);
        return readChannel;
      } catch (Exception e) {
        GoogleCloudStorageEventBus.postOnException();
        throw new IOException(
            String.format(
                "Unable to update the boundaries/Range of contentChannel %s",
                resourceId.toString()),
            e);
      }
    }

    private BlobSourceOption[] generateReadOptions(BlobId blobId) {
      List<BlobSourceOption> blobReadOptions = new ArrayList<>();
      // Use a raw stream unless the object is known to be gzip-encoded; GzipReadableByteChannel
      // blocks indefinitely when a read starts past EOF (OUT_OF_RANGE).
      blobReadOptions.add(BlobSourceOption.shouldReturnRawInputStream(!gzipEncoded));

      if (blobId.getGeneration() != null && blobId.getGeneration() > 0) {
        blobReadOptions.add(BlobSourceOption.generationMatch(blobId.getGeneration()));
      }
      if (storageOptions.getEncryptionKey() != null) {
        blobReadOptions.add(
            BlobSourceOption.decryptionKey(storageOptions.getEncryptionKey().value()));
      }
      return blobReadOptions.toArray(new BlobSourceOption[blobReadOptions.size()]);
    }

    private boolean isFooterRead() {
      return objectSize != -1
          && objectSize - currentPosition <= readOptions.getMinRangeRequestSize();
    }
  }

  @VisibleForTesting
  boolean randomAccessStatus() {
    return contentReadChannel.fileAccessManager.shouldAdaptToRandomAccess();
  }

  private static void validate(GoogleCloudStorageItemInfo itemInfo) throws IOException {
    checkNotNull(itemInfo, "itemInfo cannot be null");
    StorageResourceId resourceId = itemInfo.getResourceId();
    checkArgument(
        resourceId.isStorageObject(), "Can not open a non-file object for read: %s", resourceId);
    if (!itemInfo.exists()) {
      GoogleCloudStorageEventBus.postOnException();
      throw new FileNotFoundException(String.format("Item not found: %s", resourceId));
    }
  }

  private IOException convertError(Exception error) {
    String msg = String.format("Error reading '%s'", resourceId);
    GoogleCloudStorageEventBus.postOnException();
    if (error instanceof EOFException) {
      return (EOFException) error;
    }
    switch (errorExtractor.getErrorType(error)) {
      case NOT_FOUND:
        return createFileNotFoundException(
            resourceId.getBucketName(), resourceId.getObjectName(), new IOException(msg, error));
      case OUT_OF_RANGE:
        return (IOException) new EOFException(msg).initCause(error);
      default:
        return new IOException(msg, error);
    }
  }

  /** Validates that the given position is valid for this channel. */
  private void validatePosition(long position) throws IOException {
    if (position < 0) {
      GoogleCloudStorageEventBus.postOnException();
      throw new EOFException(
          String.format(
              "Invalid seek offset: position value (%d) must be >= 0 for '%s'",
              position, resourceId));
    }

    if (objectSize >= 0 && position >= objectSize) {
      GoogleCloudStorageEventBus.postOnException();
      throw new EOFException(
          String.format(
              "Invalid seek offset: position value (%d) must be between 0 and %d for '%s'",
              position, objectSize, resourceId));
    }
  }

  /** Throws if this channel is not currently open. */
  private void throwIfNotOpen() throws IOException {
    if (!isOpen()) {
      GoogleCloudStorageEventBus.postOnException();
      throw new ClosedChannelException();
    }
  }

  /** A channel that returns the remaining bytes of {@code prefix} before those of a delegate. */
  private static final class PrefixedReadableByteChannel implements ReadableByteChannel {

    private final ByteBuffer prefix;
    private final ReadableByteChannel delegate;

    PrefixedReadableByteChannel(ByteBuffer prefix, ReadableByteChannel delegate) {
      this.prefix = prefix;
      this.delegate = delegate;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
      if (!prefix.hasRemaining()) {
        return delegate.read(dst);
      }
      int bytesToCopy = min(prefix.remaining(), dst.remaining());
      int limit = prefix.limit();
      prefix.limit(prefix.position() + bytesToCopy);
      dst.put(prefix);
      prefix.limit(limit);
      return bytesToCopy;
    }

    @Override
    public boolean isOpen() {
      return delegate.isOpen();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }

  public static ApiFuture<BlobInfo> getBlobInfoFromReadChannelFunction(ReadChannel readChannel) {
    // This method relies on the internal implementation details of the Google Cloud Storage client
    // library (specifically field names and method names). If the underlying library changes,
    // this reflection logic might break. In that case, we catch the exception and fallback to
    // explicit metadata fetching, ensuring robustness at the cost of an extra API call.
    try {
      ReadChannel targetChannel = readChannel;
      String channelClassName = targetChannel.getClass().getName();
      if (channelClassName.endsWith(OTEL_DECORATED_READ_CHANNEL)) {
        Field readerField = targetChannel.getClass().getDeclaredField("reader");
        readerField.setAccessible(true);
        targetChannel = (ReadChannel) readerField.get(targetChannel);
        channelClassName = targetChannel.getClass().getName();
      }
      if (channelClassName.endsWith(STORAGE_READ_CHANNEL)
          || channelClassName.endsWith(GRPC_BLOB_READ_CHANNEL)) {
        Method getObjectMethod = targetChannel.getClass().getMethod("getObject");
        getObjectMethod.setAccessible(true);
        return (ApiFuture<BlobInfo>) getObjectMethod.invoke(targetChannel);
      } else {
        return ApiFutures.immediateFailedFuture(
            new IllegalArgumentException(
                "Unsupported ReadChannel implementation: " + channelClassName));
      }
    } catch (Exception e) {
      return ApiFutures.immediateFailedFuture(
          new IllegalStateException(
              "Failed to get object info from " + readChannel.getClass().getName(), e));
    }
  }
}
