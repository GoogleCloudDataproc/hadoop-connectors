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

import static com.google.api.client.util.Preconditions.checkArgument;
import static com.google.api.client.util.Preconditions.checkNotNull;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageExceptions.createFileNotFoundException;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.nullToEmpty;
import static java.lang.Math.max;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.cloud.hadoop.util.GoogleCloudStorageEventBus;
import com.google.cloud.hadoop.util.InvocationIdPropagatingExecutorService;
import com.google.cloud.storage.*;
import com.google.cloud.storage.ZeroCopySupport.DisposableByteString;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.GoogleLogger;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.protobuf.ByteString;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

public final class GoogleCloudStorageBidiReadChannel implements ReadVectoredSeekableByteChannel {
  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();
  private static final int EOF = -1;
  // Runs work that must finish even after the client is closed, when boundedThreadPool rejects
  // tasks. The work can block, so it must not run on the thread that completes a session. Idle
  // threads exit after a minute, so the executor does not have to be shut down.
  private static final ExecutorService BACKGROUND_EXECUTOR =
      Executors.newCachedThreadPool(
          new ThreadFactoryBuilder().setNameFormat("bidi-background-%d").setDaemon(true).build());
  private StorageResourceId resourceId;
  private BlobId blobId;
  private volatile ApiFuture<BlobReadSession> sessionFuture;
  private volatile BlobReadSession blobReadSession;
  private final ExecutorService boundedThreadPool;
  private static final String GZIP_ENCODING = "gzip";
  private volatile long objectSize = -1;
  private volatile boolean open = true;
  private volatile boolean metadataInitialized = false;

  private final Storage storage;
  private final GoogleCloudStorageReadOptions readOptions;
  private boolean gzipEncoded = false;
  private final Duration readTimeout;
  private long position = 0;
  private byte[] footerContent;
  private ByteBuffer internalBuffer;
  private long bufferStartPosition = -1;

  private final boolean isSpeculativeMetadata;
  private final BidiChannelCallback callback;
  private volatile long lastAccessTimeNs;
  private volatile boolean failed = false;
  private final AtomicBoolean closeTriggered = new AtomicBoolean(false);
  private final AtomicInteger pendingReads = new AtomicInteger(0);
  private final AtomicBoolean returnTriggered = new AtomicBoolean(false);

  public GoogleCloudStorageBidiReadChannel(
      Storage storage,
      StorageResourceId resourceId,
      @Nullable GoogleCloudStorageItemInfo itemInfo,
      GoogleCloudStorageReadOptions readOptions,
      ExecutorService boundedThreadPool)
      throws IOException {
    this(storage, resourceId, itemInfo, readOptions, boundedThreadPool, false, null);
  }

  public GoogleCloudStorageBidiReadChannel(
      Storage storage,
      StorageResourceId resourceId,
      @Nullable GoogleCloudStorageItemInfo itemInfo,
      GoogleCloudStorageReadOptions readOptions,
      ExecutorService boundedThreadPool,
      boolean isSpeculativeMetadata,
      @Nullable BidiChannelCallback callback)
      throws IOException {
    this.storage = storage;
    this.resourceId = resourceId;
    this.readOptions = readOptions;
    this.boundedThreadPool = boundedThreadPool;
    this.readTimeout = readOptions.getGrpcReadTimeout();
    this.isSpeculativeMetadata = isSpeculativeMetadata;
    this.callback = callback;
    this.lastAccessTimeNs = System.nanoTime();

    if (itemInfo != null) {
      if (isSpeculativeMetadata) {
        this.objectSize = itemInfo.getSize();
        this.gzipEncoded = false;
      } else {
        validate(itemInfo);
        initMetadata(
            itemInfo.getContentEncoding(), itemInfo.getSize(), itemInfo.getContentGeneration());
      }
    } else if (readOptions.isFastFailOnNotFoundEnabled()) {
      fetchMetadata();
    }

    // Reads the field, not the parameter, because initMetadata() adds the generation to the field.
    Long generationId =
        this.resourceId.getGenerationId() > 0 ? this.resourceId.getGenerationId() : null;

    this.blobId = BlobId.of(resourceId.getBucketName(), resourceId.getObjectName(), generationId);
    this.sessionFuture = storage.blobReadSession(blobId);
    this.blobReadSession = null;
  }

  private synchronized BlobReadSession getBlobReadSession() throws IOException {
    if (blobReadSession == null) {
      BlobReadSession readSession = null;
      try {
        readSession = sessionFuture.get(readOptions.getBidiClientTimeout(), TimeUnit.SECONDS);
      } catch (InterruptedException | ExecutionException | TimeoutException e) {
        failed = true;
        GoogleCloudStorageEventBus.postOnException();
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        if (isNotFound(e)) {
          throw createFileNotFoundException(resourceId, new IOException(e));
        }
        throw new IOException("Failed to get BlobReadSession", e);
      }
      this.blobReadSession = readSession;
    }
    return blobReadSession;
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    lastAccessTimeNs = System.nanoTime();
    pendingReads.incrementAndGet();
    try {
      throwIfNotOpen();
    } catch (IOException e) {
      decrementPendingReads(1);
      throw e;
    }
    try {
      if (!dst.hasRemaining()) {
        return 0;
      }
      ensureMetadataInitialized();

      if (position >= objectSize) {
        return EOF;
      }

      // Attempt to service the read from the footer cache logic.
      // This method will handle both reading from an existing cache and populating it if necessary.
      // It returns an Optional<Integer>:
      //  - If present, the read was handled by the cache, and the value is the bytes read.
      //  - If empty, the read is not in the footer range, and a standard read should be performed.
      Optional<Integer> bytesReadFromCache = tryReadFromFooter(dst);
      if (bytesReadFromCache.isPresent()) {
        int bytesRead = bytesReadFromCache.get();
        failed = false;
        return bytesRead;
      }

      if (isBufferValid()) {
        int bytesRead = readBytesFromInternalBuffer(dst);
        failed = false;
        return bytesRead;
      }

      if (dst.remaining() >= readOptions.getMinRangeRequestSize()) {
        int bytesRead = performStandardRead(dst);
        failed = false;
        return bytesRead;
      }

      // For small requests, refill the buffer using the same consistent chunk size.
      refillInternalBuffer();

      // Tried to refill buffer but buffer is still invalid, it means there was no data left to get.
      // Therefore, we have reached the end of the file and must return -1.
      if (!isBufferValid()) {
        failed = false;
        return -1;
      }

      int bytesRead = readBytesFromInternalBuffer(dst);
      failed = false;
      return bytesRead;
    } catch (IOException e) {
      failed = true;
      throw e;
    } finally {
      decrementPendingReads(1);
    }
  }

  public long position() throws IOException {
    return position;
  }

  @Override
  public SeekableByteChannel position(long newPosition) throws IOException {
    throwIfNotOpen();
    validatePosition(newPosition);
    if (newPosition == this.position) {
      return this;
    }

    logger.atFinest().log(
        "Seek from %d to %d position for '%s'", this.position, newPosition, resourceId);

    this.position = newPosition;

    if (isBufferValid()) {
      internalBuffer.position((int) (newPosition - bufferStartPosition));
    } else {
      invalidateBuffer();
    }

    return this;
  }

  @Override
  public int write(ByteBuffer src) throws IOException {
    GoogleCloudStorageEventBus.postOnException();
    throw new UnsupportedOperationException("Cannot mutate read-only channel");
  }

  @Override
  public long size() throws IOException {
    throwIfNotOpen();

    // Lazily fetch the size if it's not available yet
    ensureMetadataInitialized();

    return objectSize;
  }

  @Override
  public SeekableByteChannel truncate(long size) throws IOException {
    GoogleCloudStorageEventBus.postOnException();
    throw new UnsupportedOperationException("Cannot truncate a read-only channel");
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public void close() throws IOException {
    if (!closeTriggered.compareAndSet(false, true)) {
      return;
    }
    if (pendingReads.get() != 0) {
      return;
    }
    if (returnTriggered.compareAndSet(false, true)) {
      if (callback != null && !failed) {
        callback.returnChannel(resourceId, this);
      } else {
        actualClose();
      }
    }
  }

  void actualClose() {
    closeTriggered.set(true);
    if (open) {
      logger.atFinest().log("Closing channel for '%s'", resourceId);
      try {
        if (blobReadSession != null) {
          blobReadSession.close();
        } else if (sessionFuture != null) {
          closeSession(sessionFuture);
        }
      } catch (Exception e) {
        GoogleCloudStorageEventBus.postOnException();
        logger.atWarning().withCause(e).log(
            "Exception occurred while closing channel '%s'", resourceId);
      } finally {
        blobReadSession = null;
        open = false;
      }
    }
  }

  /** Closes the session, or waits in the background to close it if it is still opening. */
  private void closeSession(ApiFuture<BlobReadSession> session) {
    if (session.isDone()) {
      closeOpenedSession(session);
    } else {
      // Cancelling the future would leave the session's stream open.
      session.addListener(() -> closeOpenedSession(session), BACKGROUND_EXECUTOR);
    }
  }

  private void closeOpenedSession(ApiFuture<BlobReadSession> session) {
    try {
      // Unlike get(), getDone() also returns the session if the thread is interrupted.
      BlobReadSession readSession = Futures.getDone(session);
      if (readSession != null) {
        readSession.close();
      }
    } catch (Exception e) {
      logger.atFine().withCause(e).log(
          "Failed to get/close completed BlobReadSession during close() for '%s'", resourceId);
    }
  }

  private void decrementPendingReads(int count) {
    if (pendingReads.addAndGet(-count) != 0 || !closeTriggered.get()) {
      return;
    }
    if (returnTriggered.compareAndSet(false, true)) {
      if (callback != null && !failed) {
        callback.returnChannel(resourceId, this);
      } else {
        actualClose();
      }
    }
  }

  private void decrementAndCheckClose() {
    decrementPendingReads(1);
  }

  @Override
  public void readVectored(List<VectoredIORange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    lastAccessTimeNs = System.nanoTime();
    logger.atFiner().log("readVectored() called for BlobId=%s", blobId.toString());
    pendingReads.addAndGet(ranges.size());
    try {
      throwIfNotOpen();
    } catch (IOException e) {
      decrementPendingReads(ranges.size());
      throw e;
    }
    int queuedRangesCount = 0;
    try {
      ensureMetadataInitialized();
      long vectoredReadStartTime = System.currentTimeMillis();
      BlobReadSession session = getBlobReadSession();
      for (VectoredIORange range : ranges) {
        ApiFuture<DisposableByteString> futureBytes =
            session.readAs(
                ReadProjectionConfigs.asFutureByteString()
                    .withRangeSpec(RangeSpec.of(range.getOffset(), range.getLength())));
        ApiFutures.addCallback(
            futureBytes,
            new ApiFutureCallback<>() {
              @Override
              public void onFailure(Throwable t) {
                failed = true;
                range.getData().completeExceptionally(t);
                logger.atFiner().log(
                    "Vectored Read failed for range starting from %d with length %d",
                    range.getOffset(), range.getLength());
                decrementAndCheckClose();
              }

              @Override
              public void onSuccess(DisposableByteString disposableByteString) {
                try {
                  long bytesRead =
                      processBytesAndCompleteRange(disposableByteString, range, allocate);
                  logger.atFiner().log(
                      "Vectored Read successful for range starting from %d with length %d.Total Bytes Read are: %d within %d ms",
                      range.getOffset(),
                      range.getLength(),
                      bytesRead,
                      System.currentTimeMillis() - vectoredReadStartTime);
                } catch (Throwable t) {
                  failed = true;
                  range.getData().completeExceptionally(t);
                  logger.atFiner().log(
                      "Vectored Read failed for range starting from %d with length %d",
                      range.getOffset(), range.getLength());
                } finally {
                  decrementAndCheckClose();
                }
              }
            },
            InvocationIdPropagatingExecutorService.bind(boundedThreadPool));
        queuedRangesCount++;
      }
    } catch (Throwable t) {
      failed = true;
      int unqueued = ranges.size() - queuedRangesCount;
      if (unqueued > 0) {
        decrementPendingReads(unqueued);
      }
      if (t instanceof IOException) {
        throw (IOException) t;
      }
      throw new IOException(t);
    }
  }

  private long processBytesAndCompleteRange(
      DisposableByteString disposableByteString,
      VectoredIORange range,
      IntFunction<ByteBuffer> allocate)
      throws IOException {
    long bytesRead = 0;
    // try-with-resources ensures the DisposableByteString is closed, releasing its memory
    try (DisposableByteString dbs = disposableByteString) {
      ByteString byteString = dbs.byteString();
      int size = byteString.size();
      bytesRead += size;
      ByteBuffer buf = allocate.apply(size);
      for (ByteBuffer b : byteString.asReadOnlyByteBufferList()) {
        buf.put(b);
      }
      buf.flip();
      range.getData().complete(buf);
    }
    return bytesRead;
  }

  private void throwIfNotOpen() throws IOException {
    if (!isOpen() || closeTriggered.get()) {
      GoogleCloudStorageEventBus.postOnException();
      throw new ClosedChannelException();
    }
  }

  protected void initMetadata(@Nullable String encoding, long sizeFromMetadata, long generation)
      throws UnsupportedOperationException {
    checkState(!metadataInitialized, "Metadata already initialized");

    gzipEncoded = nullToEmpty(encoding).contains(GZIP_ENCODING);
    // TODO(dhritichopra) Add Support for GZIP Encoding
    if (gzipEncoded) {
      GoogleCloudStorageEventBus.postOnException();
      throw new UnsupportedOperationException("Gzip Encoded Files are not supported");
    }

    objectSize = sizeFromMetadata;

    if (!resourceId.hasGenerationId()) {
      resourceId =
          new StorageResourceId(resourceId.getBucketName(), resourceId.getObjectName(), generation);
      blobId = BlobId.of(resourceId.getBucketName(), resourceId.getObjectName(), generation);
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

  // Helper functions related to Footer Caching.

  /**
   * Check if the read is current position of the channel belongs to the last Range Request. If yes
   * that will be cached as the footer and future requests in the footer region will be served from
   * the cache.
   */
  @VisibleForTesting
  public boolean isFooterRead() {
    return objectSize - position <= readOptions.getMinRangeRequestSize();
  }

  /**
   * Function to cache the complete last range request as the footer if the footer is not already
   * cached.
   */
  @VisibleForTesting
  public void cacheFooter()
      throws InterruptedException, ExecutionException, TimeoutException, IOException {
    long footerStartPosition = max(0, objectSize - readOptions.getMinRangeRequestSize());
    long footerSize = objectSize - footerStartPosition;

    if (footerSize <= 0) {
      return;
    }

    logger.atFiner().log(
        "Prefetching footer for '%s'. Position: %d, Size: %d",
        resourceId, footerStartPosition, footerSize);
    try (DisposableByteString dbs = readBytes(footerStartPosition, footerSize)) {
      ByteString byteString = dbs.byteString();
      if (byteString.size() != footerSize) {
        throw new IOException(
            String.format(
                "Failed to read complete footer for '%s'. Expected %d, got %d",
                resourceId, footerSize, byteString.size()));
      }
      this.footerContent = byteString.toByteArray();
    }
    logger.atFiner().log("Prefetched %d bytes footer for '%s'", footerContent.length, resourceId);
  }

  /** Serve the data from the cached footer if the footer Cache is already populated */
  @VisibleForTesting
  public int readFromCache(ByteBuffer dst) {
    // Calculate offset inside the footerContent byte array

    long footerStartPosition = objectSize - footerContent.length;

    // The Offset in the cache array will be the number bytes to start reading from the beginning of
    // the footer.
    int offsetInFooterCache = (int) (position - footerStartPosition);

    // The number of bytes we read is limited by dst buffer remaining and cache remaining
    int bytesToCopy = Math.min(dst.remaining(), footerContent.length - offsetInFooterCache);

    if (bytesToCopy <= 0) {
      return 0;
    }

    dst.put(footerContent, offsetInFooterCache, bytesToCopy);
    position += bytesToCopy;
    return bytesToCopy;
  }

  /**
   * Attempts to fulfill the read request from the footer cache.
   *
   * <p>If the footer is already cached and the read is within its range, it reads from the cache.
   * If the footer is not cached but the read is in the footer region, it fetches the footer, caches
   * it, and then reads from the new cache.
   *
   * @return An {@link Optional} containing the number of bytes read if the request was handled by
   *     the cache, or {@link Optional#empty()} if the request is not a footer request.
   * @throws IOException if fetching the footer fails.
   */
  private Optional<Integer> tryReadFromFooter(ByteBuffer dst) throws IOException {
    // The footer is already cached and our read position is within it.
    if (footerContent != null && position >= objectSize - footerContent.length) {
      int bytesRead = readFromCache(dst);
      return Optional.of(bytesRead);
    }

    // The footer is not cached, but we should fetch it as position is in range.
    boolean shouldPrefetchFooter =
        !gzipEncoded
            && footerContent == null
            && isFooterRead()
            && !readOptions.isReadExactRequestedBytesEnabled();

    if (shouldPrefetchFooter) {
      try {
        cacheFooter();
        // After caching, read the requested part from the new cache.
        int bytesRead = readFromCache(dst);
        return Optional.of(bytesRead);
      } catch (InterruptedException | ExecutionException | TimeoutException e) {
        GoogleCloudStorageEventBus.postOnException();
        throw new IOException(String.format("Footer prefetch failed on %s", resourceId), e);
      }
    }

    // If neither case was met, this read is not for the footer.
    return Optional.empty();
  }

  // Helper functions for the Look ahead read buffer.
  public boolean isBufferValid() {
    return internalBuffer != null
        && position >= bufferStartPosition
        && position < bufferStartPosition + internalBuffer.limit();
  }

  private void invalidateBuffer() {
    internalBuffer = null;
    bufferStartPosition = -1;
  }

  @VisibleForTesting
  public int readBytesFromInternalBuffer(ByteBuffer dst) {
    int bytesToRead = Math.min(dst.remaining(), internalBuffer.remaining());
    if (bytesToRead == 0) return 0;

    byte[] tempArray = new byte[bytesToRead];
    internalBuffer.get(tempArray);
    dst.put(tempArray);

    position += bytesToRead;
    return bytesToRead;
  }

  /** Refills the internal buffer by fetching a fixed-size chunk from GCS. */
  @VisibleForTesting
  public void refillInternalBuffer() throws IOException {
    invalidateBuffer();
    if (position >= objectSize) return;

    long bytesToRequest = Math.min(readOptions.getMinRangeRequestSize(), objectSize - position);

    if (bytesToRequest <= 0) return;

    try (DisposableByteString dbs = readBytes(position, bytesToRequest)) {
      ByteString byteString = dbs.byteString();
      if (!byteString.isEmpty()) {
        this.bufferStartPosition = position;

        // TODO(dhritichopra): This is a temporary fix for memory leak, better alternatives need to
        // be explored.
        byte[] copiedBytes = byteString.toByteArray();
        this.internalBuffer = ByteBuffer.wrap(copiedBytes);
      }
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      throw new IOException(
          String.format("Look ahead read failed on %s at position %d", resourceId, position), e);
    }
  }

  /**
   * Performs a standard read from the current position.
   *
   * @param dst The destination buffer for the read operation.
   * @return The number of bytes read, or -1 if the end of the stream is reached.
   * @throws IOException if the read operation fails.
   */
  @VisibleForTesting
  public int performStandardRead(ByteBuffer dst) throws IOException {
    logger.atFinest().log(
        "Reading up to %d bytes at position %d from '%s'", dst.remaining(), position, resourceId);

    long bytesToRequest = Math.min(dst.remaining(), objectSize - position);

    int bytesRead;

    try (DisposableByteString dbs = readBytes(position, bytesToRequest)) {
      ByteString byteString = dbs.byteString();
      bytesRead = byteString.size();

      if (bytesRead == 0 && position < objectSize) {
        throw new IOException(
            String.format("Read 0 bytes without blocking from object: '%s'", resourceId));
      }

      if (bytesRead > 0) {
        byteString.copyTo(dst);
        position += bytesRead;
      }
    } catch (IOException e) {
      failed = true;
      throw e;
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      failed = true;
      GoogleCloudStorageEventBus.postOnException();
      throw new IOException(
          String.format("Read failed on %s at position %d", resourceId, position), e);
    }
    return bytesRead > 0 ? bytesRead : EOF;
  }

  /**
   * Reads a range of bytes from the object and returns the disposable, zero-copy resource. The
   * CALLER of this method is responsible for closing the returned resource, typically with a
   * try-with-resources block.
   */
  private DisposableByteString readBytes(long offset, long length)
      throws InterruptedException, ExecutionException, TimeoutException, IOException {
    ApiFuture<DisposableByteString> futureBytes =
        getBlobReadSession()
            .readAs(
                ReadProjectionConfigs.asFutureByteString()
                    .withRangeSpec(RangeSpec.of(offset, length)));
    return futureBytes.get(readTimeout.toNanos(), TimeUnit.NANOSECONDS);
  }

  void ensureMetadataInitialized() throws IOException {
    // First check (lock-free fast path)
    if (metadataInitialized) {
      return;
    }

    synchronized (this) {
      // Second check (thread-safe, protects against race conditions)
      if (metadataInitialized) {
        return;
      }

      try {
        if (this.sessionFuture != null) {
          // Resolve the ApiFuture to get the actual BlobReadSession object.
          // We use the configured BidiClientTimeout to prevent the reading thread
          // from blocking indefinitely if the future hangs.
          BlobReadSession session =
              this.sessionFuture.get(readOptions.getBidiClientTimeout(), TimeUnit.SECONDS);

          BlobInfo blobInfo = session.getBlobInfo();
          if (blobInfo != null) {
            long realSize = blobInfo.getSize();
            if (isSpeculativeMetadata && this.objectSize >= 0 && realSize != this.objectSize) {
              blobInfo = handleSizeMismatch(session, realSize);
              realSize = blobInfo.getSize();
            }

            initMetadata(blobInfo.getContentEncoding(), realSize, blobInfo.getGeneration());
            return;
          }
        }
      } catch (InterruptedException e) {
        GoogleCloudStorageEventBus.postOnException();
        Thread.currentThread().interrupt();
        logger.atWarning().withCause(e).log(
            "Interrupted while waiting for BlobReadSession initialization for '%s'", resourceId);
        throw new IOException("Thread interrupt received.", e);
      } catch (ExecutionException e) {
        GoogleCloudStorageEventBus.postOnException();
        // If the future failed, the network call failed (e.g. 404 Not Found).
        // We extract the underlying cause and immediately throw to prevent a redundant fallback
        // call.
        if (isNotFound(e)) {
          throw createFileNotFoundException(resourceId, new IOException(e));
        }
        logger.atWarning().withCause(e).log(
            "Failed to get metadata from BlobReadSession future for '%s'", resourceId);
      } catch (TimeoutException e) {
        GoogleCloudStorageEventBus.postOnException();
        logger.atWarning().withCause(e).log(
            "Timeout waiting for BlobReadSession initialization for '%s'", resourceId);
      }

      // Fallback: If the session didn't have it, or the future failed to resolve, do the explicit
      // network call
      logger.atInfo().log("Fallback to explicit metadata fetch for '%s'", resourceId);
      fetchMetadata();
    }
  }

  private static boolean isNotFound(Exception sessionFailure) {
    Throwable cause = sessionFailure.getCause();
    return cause instanceof StorageException && ((StorageException) cause).getCode() == 404;
  }

  private BlobInfo handleSizeMismatch(BlobReadSession staleSession, long realSize)
      throws IOException, InterruptedException, ExecutionException, TimeoutException {
    logger.atWarning().log(
        "Size mismatch detected for '%s' (speculative: %d, real: %d). Triggering recovery.",
        resourceId, this.objectSize, realSize);

    if (callback != null) {
      callback.invalidate(resourceId);
    }

    try {
      staleSession.close();
    } catch (Exception e) {
      logger.atWarning().withCause(e).log(
          "Failed to close stale session during recovery for '%s'", resourceId);
    }

    this.blobReadSession = null;
    this.blobId = BlobId.of(resourceId.getBucketName(), resourceId.getObjectName(), null);
    this.sessionFuture = storage.blobReadSession(blobId);

    // Block on new session
    BlobReadSession newSession =
        this.sessionFuture.get(readOptions.getBidiClientTimeout(), TimeUnit.SECONDS);
    BlobInfo newBlobInfo = newSession.getBlobInfo();
    if (newBlobInfo == null) {
      throw new IOException("Failed to resolve metadata after silent re-open");
    }
    return newBlobInfo;
  }

  private void fetchMetadata() throws IOException {
    try {
      BlobId metadataBlobId =
          BlobId.of(
              resourceId.getBucketName(),
              resourceId.getObjectName(),
              resourceId.hasGenerationId() ? resourceId.getGenerationId() : null);

      Blob blob =
          storage.get(
              metadataBlobId,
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

  long getLastAccessTimeNs() {
    return lastAccessTimeNs;
  }

  long getGeneration() {
    return resourceId.getGenerationId();
  }

  void resetState() {
    this.position = 0;
    this.bufferStartPosition = -1;
    this.internalBuffer = null;
    this.footerContent = null;
    this.closeTriggered.set(false);
    this.returnTriggered.set(false);
    this.pendingReads.set(0);
    this.lastAccessTimeNs = System.nanoTime();
  }
}
