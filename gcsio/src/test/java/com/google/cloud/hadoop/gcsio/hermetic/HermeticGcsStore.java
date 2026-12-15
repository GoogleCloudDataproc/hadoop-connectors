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

package com.google.cloud.hadoop.gcsio.hermetic;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.api.client.util.DateTime;
import com.google.api.services.storage.model.Bucket;
import com.google.api.services.storage.model.StorageObject;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.Hashing;
import com.google.common.io.BaseEncoding;
import com.google.common.primitives.Ints;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;

/**
 * Thread-safe, deterministic in-memory GCS state store backing {@link HermeticHttpTransport}.
 *
 * <p>Stores buckets and flat objects in lexicographic order with monotonic generation numbers,
 * base64 CRC32C checksums, and standard GCS precondition checks.
 */
public final class HermeticGcsStore {

  private static final Clock DEFAULT_CLOCK =
      Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);

  private final Clock clock;
  private final AtomicLong generationSeq = new AtomicLong(1L);
  private final Map<String, BucketRecord> buckets = new HashMap<>();
  private final Map<String, NavigableMap<String, StoredObject>> objectsByBucket = new HashMap<>();

  public HermeticGcsStore() {
    this(DEFAULT_CLOCK);
  }

  public HermeticGcsStore(Clock clock) {
    this.clock = checkNotNull(clock, "clock must not be null");
  }

  public synchronized BucketRecord createBucket(String bucketName) {
    return createBucket(bucketName, /* hierarchicalNamespaceEnabled= */ false);
  }

  public synchronized BucketRecord createBucket(
      String bucketName, boolean hierarchicalNamespaceEnabled) {
    checkArgument(bucketName != null && !bucketName.isEmpty(), "bucketName must be non-empty");
    if (buckets.containsKey(bucketName)) {
      throw StoreException.conflict("Bucket already exists: " + bucketName);
    }
    BucketRecord record =
        new BucketRecord(
            bucketName, "US", "STANDARD", hierarchicalNamespaceEnabled, clock.millis(), 1L);
    buckets.put(bucketName, record);
    objectsByBucket.put(bucketName, new TreeMap<>());
    return record;
  }

  public synchronized BucketRecord getBucket(String bucketName) {
    BucketRecord record = buckets.get(bucketName);
    if (record == null) {
      throw StoreException.notFound("Bucket not found: " + bucketName);
    }
    return record;
  }

  public synchronized void deleteBucket(String bucketName) {
    getBucket(bucketName);
    if (!objectsByBucket.get(bucketName).isEmpty()) {
      throw StoreException.conflict("Bucket is not empty: " + bucketName);
    }
    buckets.remove(bucketName);
    objectsByBucket.remove(bucketName);
  }

  public synchronized StoredObject putObject(
      String bucketName,
      String objectName,
      byte[] content,
      @Nullable String contentType,
      @Nullable String contentEncoding,
      @Nullable Map<String, String> metadata,
      @Nullable Long ifGenerationMatch,
      @Nullable Long ifMetagenerationMatch) {
    NavigableMap<String, StoredObject> bucketObjects = requireBucketObjects(bucketName);
    checkArgument(objectName != null && !objectName.isEmpty(), "objectName must be non-empty");
    checkPreconditions(bucketObjects.get(objectName), ifGenerationMatch, ifMetagenerationMatch);

    byte[] copy = Arrays.copyOf(checkNotNull(content, "content must not be null"), content.length);
    long nowMs = clock.millis();
    StoredObject stored =
        new StoredObject(
            bucketName,
            objectName,
            generationSeq.getAndIncrement(),
            1L,
            copy,
            contentType == null ? "application/octet-stream" : contentType,
            contentEncoding,
            metadata == null ? ImmutableMap.of() : ImmutableMap.copyOf(metadata),
            computeCrc32c(copy),
            nowMs,
            nowMs);
    bucketObjects.put(objectName, stored);
    return stored;
  }

  public synchronized StoredObject getObject(String bucketName, String objectName) {
    StoredObject stored = requireBucketObjects(bucketName).get(objectName);
    if (stored == null) {
      throw StoreException.notFound("Object not found: " + bucketName + "/" + objectName);
    }
    return stored;
  }

  public synchronized void deleteObject(
      String bucketName,
      String objectName,
      @Nullable Long ifGenerationMatch,
      @Nullable Long ifMetagenerationMatch) {
    NavigableMap<String, StoredObject> bucketObjects = requireBucketObjects(bucketName);
    StoredObject existing = bucketObjects.get(objectName);
    if (existing == null) {
      throw StoreException.notFound("Object not found: " + bucketName + "/" + objectName);
    }
    checkPreconditions(existing, ifGenerationMatch, ifMetagenerationMatch);
    bucketObjects.remove(objectName);
  }

  /** Atomically renames all objects starting with {@code oldPrefix} to {@code newPrefix}. */
  public synchronized int renamePrefix(String bucketName, String oldPrefix, String newPrefix) {
    NavigableMap<String, StoredObject> bucketObjects = requireBucketObjects(bucketName);
    checkArgument(oldPrefix != null && !oldPrefix.isEmpty(), "oldPrefix must be non-empty");
    checkArgument(newPrefix != null && !newPrefix.isEmpty(), "newPrefix must be non-empty");
    List<StoredObject> matches = new ArrayList<>();
    for (Map.Entry<String, StoredObject> entry :
        bucketObjects.tailMap(oldPrefix, true).entrySet()) {
      if (!entry.getKey().startsWith(oldPrefix)) {
        break;
      }
      matches.add(entry.getValue());
    }
    for (StoredObject obj : matches) {
      bucketObjects.remove(obj.name());
      String renamed = newPrefix + obj.name().substring(oldPrefix.length());
      bucketObjects.put(
          renamed, obj.withName(renamed, generationSeq.getAndIncrement(), clock.millis()));
    }
    return matches.size();
  }

  private NavigableMap<String, StoredObject> requireBucketObjects(String bucketName) {
    NavigableMap<String, StoredObject> bucketObjects = objectsByBucket.get(bucketName);
    if (bucketObjects == null) {
      throw StoreException.notFound("Bucket not found: " + bucketName);
    }
    return bucketObjects;
  }

  private static void checkPreconditions(
      @Nullable StoredObject existing,
      @Nullable Long ifGenerationMatch,
      @Nullable Long ifMetagenerationMatch) {
    if (ifGenerationMatch != null) {
      long currentGen = existing == null ? 0L : existing.generation();
      if (currentGen != ifGenerationMatch) {
        throw StoreException.preconditionFailed(
            "ifGenerationMatch failed: expected " + ifGenerationMatch + ", got " + currentGen);
      }
    }
    if (ifMetagenerationMatch != null) {
      long currentMeta = existing == null ? 0L : existing.metageneration();
      if (currentMeta != ifMetagenerationMatch) {
        throw StoreException.preconditionFailed(
            "ifMetagenerationMatch failed: expected "
                + ifMetagenerationMatch
                + ", got "
                + currentMeta);
      }
    }
  }

  static String computeCrc32c(byte[] data) {
    return BaseEncoding.base64().encode(Ints.toByteArray(Hashing.crc32c().hashBytes(data).asInt()));
  }

  /** Immutable metadata for a bucket in {@link HermeticGcsStore}. */
  public record BucketRecord(
      String name,
      String location,
      String storageClass,
      boolean hierarchicalNamespaceEnabled,
      long timeCreatedMs,
      long metageneration) {

    public Bucket toBucketModel() {
      Bucket bucket =
          new Bucket()
              .setName(name)
              .setLocation(location)
              .setStorageClass(storageClass)
              .setTimeCreated(new DateTime(timeCreatedMs))
              .setUpdated(new DateTime(timeCreatedMs))
              .setMetageneration(metageneration);
      if (hierarchicalNamespaceEnabled) {
        bucket.setHierarchicalNamespace(new Bucket.HierarchicalNamespace().setEnabled(true));
      }
      return bucket;
    }
  }

  /** Immutable stored object snapshot in {@link HermeticGcsStore}. */
  public record StoredObject(
      String bucket,
      String name,
      long generation,
      long metageneration,
      byte[] content,
      String contentType,
      @Nullable String contentEncoding,
      ImmutableMap<String, String> metadata,
      String crc32c,
      long timeCreatedMs,
      long updatedMs) {

    public byte[] contentCopy() {
      return Arrays.copyOf(content, content.length);
    }

    StoredObject withName(String newName, long newGeneration, long nowMs) {
      return new StoredObject(
          bucket,
          newName,
          newGeneration,
          1L,
          content,
          contentType,
          contentEncoding,
          metadata,
          crc32c,
          nowMs,
          nowMs);
    }

    public StorageObject toStorageObject() {
      StorageObject obj =
          new StorageObject()
              .setBucket(bucket)
              .setName(name)
              .setGeneration(generation)
              .setMetageneration(metageneration)
              .setSize(BigInteger.valueOf(content.length))
              .setContentType(contentType)
              .setContentEncoding(contentEncoding)
              .setCrc32c(crc32c)
              .setTimeCreated(new DateTime(timeCreatedMs))
              .setUpdated(new DateTime(updatedMs));
      if (!metadata.isEmpty()) {
        obj.setMetadata(new HashMap<>(metadata));
      }
      return obj;
    }
  }

  /** Exception representing a GCS HTTP error status generated by {@link HermeticGcsStore}. */
  public static final class StoreException extends RuntimeException {
    private final int statusCode;
    private final String reason;

    public StoreException(int statusCode, String reason, String message) {
      super(message);
      this.statusCode = statusCode;
      this.reason = reason;
    }

    public int getStatusCode() {
      return statusCode;
    }

    public String getReason() {
      return reason;
    }

    static StoreException notFound(String message) {
      return new StoreException(404, "notFound", message);
    }

    static StoreException conflict(String message) {
      return new StoreException(409, "conflict", message);
    }

    static StoreException preconditionFailed(String message) {
      return new StoreException(412, "conditionNotMet", message);
    }
  }
}
