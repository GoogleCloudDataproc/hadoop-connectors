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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.VerificationAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;

/** Adapts {@link GcsFileInfo} metadata from GCS Analytics Core into connector {@link FileInfo}. */
final class AnalyticsCoreFileInfoAdapter {

  private AnalyticsCoreFileInfoAdapter() {}

  /** Converts a {@link GcsFileInfo} into a {@link FileInfo}. */
  static FileInfo toFileInfo(GcsFileInfo gcsFileInfo) {
    checkNotNull(gcsFileInfo, "gcsFileInfo must not be null");
    GcsItemInfo itemInfo = checkNotNull(gcsFileInfo.getItemInfo(), "itemInfo must not be null");
    GcsItemId itemId = checkNotNull(itemInfo.getItemId(), "itemId must not be null");

    if (!itemInfo.exists()) {
      return FileInfo.fromItemInfo(GoogleCloudStorageItemInfo.createNotFound(toResourceId(itemId)));
    }

    GcsItemInfo.ItemType itemType = itemInfo.getItemType();
    switch (itemType) {
      case ROOT:
        return FileInfo.ROOT_INFO;

      case BUCKET:
        return FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createBucket(
                new StorageResourceId(itemId.getBucketName()),
                itemInfo.getCreationTime(),
                itemInfo.getModificationTime(),
                itemInfo.getLocation().orElse(null),
                itemInfo.getStorageClass().orElse(null)));

      case INFERRED_DIRECTORY:
        return FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createInferredDirectory(
                new StorageResourceId(
                    itemId.getBucketName(), toDirectoryObjectName(requireObjectName(itemId)))));

      case NATIVE_FOLDER:
        return FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId(
                    itemId.getBucketName(), toDirectoryObjectName(requireObjectName(itemId))),
                itemInfo.getCreationTime(),
                itemInfo.getModificationTime(),
                /* size= */ 0L,
                /* contentType= */ null,
                /* contentEncoding= */ null,
                resolveMetadata(gcsFileInfo, itemInfo),
                /* contentGeneration= */ 0L,
                itemInfo.getMetaGeneration(),
                /* verificationAttributes= */ null));

      case PLACEHOLDER_DIRECTORY:
        {
          String dirName = toDirectoryObjectName(requireObjectName(itemId));
          Optional<Long> generation = resolveContentGeneration(itemInfo, itemId);
          StorageResourceId resourceId =
              new StorageResourceId(
                  itemId.getBucketName(),
                  dirName,
                  generation.orElse(StorageResourceId.UNKNOWN_GENERATION_ID));
          return FileInfo.fromItemInfo(
              GoogleCloudStorageItemInfo.createObject(
                  resourceId,
                  itemInfo.getCreationTime(),
                  itemInfo.getModificationTime(),
                  itemInfo.getSize(),
                  itemInfo.getContentType().orElse(null),
                  itemInfo.getContentEncoding().orElse(null),
                  resolveMetadata(gcsFileInfo, itemInfo),
                  generation.orElse(0L),
                  itemInfo.getMetaGeneration(),
                  toVerificationAttributes(itemInfo)));
        }

      case OBJECT:
        {
          String objectName = requireObjectName(itemId);
          Optional<Long> generation = resolveContentGeneration(itemInfo, itemId);
          StorageResourceId resourceId =
              new StorageResourceId(
                  itemId.getBucketName(),
                  objectName,
                  generation.orElse(StorageResourceId.UNKNOWN_GENERATION_ID));
          return FileInfo.fromItemInfo(
              GoogleCloudStorageItemInfo.createObject(
                  resourceId,
                  itemInfo.getCreationTime(),
                  itemInfo.getModificationTime(),
                  itemInfo.getSize(),
                  itemInfo.getContentType().orElse(null),
                  itemInfo.getContentEncoding().orElse(null),
                  resolveMetadata(gcsFileInfo, itemInfo),
                  generation.orElse(0L),
                  itemInfo.getMetaGeneration(),
                  toVerificationAttributes(itemInfo)));
        }
    }
    throw new IllegalArgumentException("Unsupported GcsItemInfo.ItemType: " + itemType);
  }

  /** Converts a list of {@link GcsFileInfo} entries into a list of {@link FileInfo} entries. */
  static List<FileInfo> toFileInfos(List<GcsFileInfo> gcsFileInfos) {
    checkNotNull(gcsFileInfos, "gcsFileInfos must not be null");
    List<FileInfo> result = new ArrayList<>(gcsFileInfos.size());
    for (GcsFileInfo gcsFileInfo : gcsFileInfos) {
      result.add(toFileInfo(gcsFileInfo));
    }
    return result;
  }

  private static StorageResourceId toResourceId(GcsItemId itemId) {
    if (itemId.isRoot()) {
      return StorageResourceId.ROOT;
    }
    if (itemId.isBucket()) {
      return new StorageResourceId(itemId.getBucketName());
    }
    return new StorageResourceId(
        itemId.getBucketName(),
        requireObjectName(itemId),
        itemId.getContentGeneration().orElse(StorageResourceId.UNKNOWN_GENERATION_ID));
  }

  private static String requireObjectName(GcsItemId itemId) {
    Optional<String> objectName = itemId.getObjectName();
    checkArgument(
        objectName.isPresent() && !objectName.get().isEmpty(),
        "Expected non-empty object name in GcsItemId: %s",
        itemId);
    return objectName.get();
  }

  private static String toDirectoryObjectName(String objectName) {
    return objectName.endsWith("/") ? objectName : objectName + "/";
  }

  private static Optional<Long> resolveContentGeneration(GcsItemInfo itemInfo, GcsItemId itemId) {
    return itemInfo.getContentGeneration().isPresent()
        ? itemInfo.getContentGeneration()
        : itemId.getContentGeneration();
  }

  private static Map<String, byte[]> resolveMetadata(
      GcsFileInfo gcsFileInfo, GcsItemInfo itemInfo) {
    return !gcsFileInfo.getAttributes().isEmpty()
        ? gcsFileInfo.getAttributes()
        : itemInfo.getExtendedAttributes();
  }

  @Nullable
  private static VerificationAttributes toVerificationAttributes(GcsItemInfo itemInfo) {
    return itemInfo
        .getVerificationAttributes()
        .map(attrs -> new VerificationAttributes(attrs.getMd5hash(), attrs.getCrc32c()))
        .orElse(null);
  }
}
