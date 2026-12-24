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
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.VerificationAttributes;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.net.URI;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link AnalyticsCoreFileInfoAdapter}. */
@RunWith(JUnit4.class)
public class AnalyticsCoreFileInfoAdapterTest {

  @Test
  public void toFileInfo_root_returnsRootInfo() {
    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(GcsFileInfo.ROOT_INFO);

    assertThat(fileInfo).isSameInstanceAs(FileInfo.ROOT_INFO);
    assertThat(fileInfo.isGlobalRoot()).isTrue();
    assertThat(fileInfo.isDirectory()).isTrue();
    assertThat(fileInfo.exists()).isTrue();
  }

  @Test
  public void toFileInfo_bucket_preservesTimestampsAndMetadata() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName("my-bucket").build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(bucketId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.BUCKET)
            .setCreationTime(1_000L)
            .setModificationTime(2_000L)
            .setLocation("us-central1")
            .setStorageClass("STANDARD")
            .build();
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://my-bucket/"))
            .setAttributes(ImmutableMap.of())
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.exists()).isTrue();
    assertThat(fileInfo.isDirectory()).isTrue();
    assertThat(fileInfo.getPath()).isEqualTo(URI.create("gs://my-bucket/"));
    assertThat(fileInfo.getCreationTime()).isEqualTo(1_000L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(2_000L);
    assertThat(fileInfo.getSize()).isEqualTo(0L);
  }

  @Test
  public void toFileInfo_inferredDirectory_preservesImplicitSemantics() {
    GcsItemId dirId = GcsItemId.builder().setBucketName("my-bucket").setObjectName("dir/").build();
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(GcsItemInfo.createInferredDirectory(dirId))
            .setUri(URI.create("gs://my-bucket/dir/"))
            .setAttributes(ImmutableMap.of())
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.exists()).isTrue();
    assertThat(fileInfo.isDirectory()).isTrue();
    assertThat(fileInfo.isInferredDirectory()).isTrue();
    assertThat(fileInfo.getPath()).isEqualTo(URI.create("gs://my-bucket/dir/"));
    assertThat(fileInfo.getCreationTime()).isEqualTo(0L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(0L);
    assertThat(fileInfo.getSize()).isEqualTo(0L);
  }

  @Test
  public void toFileInfo_nativeFolder_normalizesTrailingSlashAndIsNotInferred() {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName("hns-bucket").setObjectName("parent/child").build();
    GcsItemInfo itemInfo = GcsItemInfo.createFolder(folderId, 10_000L, 20_000L, 3L);
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://hns-bucket/parent/child/"))
            .setAttributes(ImmutableMap.of())
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.exists()).isTrue();
    assertThat(fileInfo.isDirectory()).isTrue();
    assertThat(fileInfo.isInferredDirectory()).isFalse();
    assertThat(fileInfo.getPath()).isEqualTo(URI.create("gs://hns-bucket/parent/child/"));
    assertThat(fileInfo.getCreationTime()).isEqualTo(10_000L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(20_000L);
    assertThat(fileInfo.getSize()).isEqualTo(0L);
    assertThat(fileInfo.getGenerationId()).isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
  }

  @Test
  public void toFileInfo_placeholderDirectory_preservesGenerationAndTrailingSlash() {
    GcsItemId dirId =
        GcsItemId.builder()
            .setBucketName("flat-bucket")
            .setObjectName("dir/")
            .setContentGeneration(77L)
            .build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(dirId)
            .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
            .setSize(0L)
            .setCreationTime(5_000L)
            .setModificationTime(6_000L)
            .setContentGeneration(77L)
            .setMetaGeneration(2L)
            .build();
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://flat-bucket/dir/"))
            .setAttributes(ImmutableMap.of("k", "v".getBytes(UTF_8)))
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.exists()).isTrue();
    assertThat(fileInfo.isDirectory()).isTrue();
    assertThat(fileInfo.isInferredDirectory()).isFalse();
    assertThat(fileInfo.getPath()).isEqualTo(URI.create("gs://flat-bucket/dir/"));
    assertThat(fileInfo.getGenerationId()).isEqualTo(77L);
    assertThat(fileInfo.getCreationTime()).isEqualTo(5_000L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(6_000L);
    assertThat(fileInfo.getAttributes().get("k")).isEqualTo("v".getBytes(UTF_8));
  }

  @Test
  public void toFileInfo_object_preservesGenerationChecksumsAttributesAndEncoding() {
    byte[] md5 = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    byte[] crc32c = new byte[] {17, 18, 19, 20};
    GcsItemId objectId =
        GcsItemId.builder()
            .setBucketName("my-bucket")
            .setObjectName("data/file with space.parquet")
            .build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(objectId)
            .setItemType(GcsItemInfo.ItemType.OBJECT)
            .setSize(4096L)
            .setCreationTime(11_000L)
            .setModificationTime(12_000L)
            .setContentType("application/octet-stream")
            .setContentEncoding("gzip")
            .setContentGeneration(42L)
            .setMetaGeneration(5L)
            .setVerificationAttributes(VerificationAttributes.create(md5, crc32c))
            .setExtendedAttributes(ImmutableMap.of("attr", "val".getBytes(UTF_8)))
            .build();
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://my-bucket/data/file%20with%20space.parquet"))
            .setAttributes(ImmutableMap.of())
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.exists()).isTrue();
    assertThat(fileInfo.isDirectory()).isFalse();
    assertThat(fileInfo.getPath())
        .isEqualTo(URI.create("gs://my-bucket/data/file%20with%20space.parquet"));
    assertThat(fileInfo.getSize()).isEqualTo(4096L);
    assertThat(fileInfo.getCreationTime()).isEqualTo(11_000L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(12_000L);
    assertThat(fileInfo.getGenerationId()).isEqualTo(42L);
    assertThat(fileInfo.getMd5Checksum()).isEqualTo(md5);
    assertThat(fileInfo.getCrc32cChecksum()).isEqualTo(crc32c);
    assertThat(fileInfo.getAttributes().get("attr")).isEqualTo("val".getBytes(UTF_8));
  }

  @Test
  public void toFileInfo_objectWithGenerationOnlyOnItemId_preservesGeneration() {
    GcsItemId objectId =
        GcsItemId.builder()
            .setBucketName("my-bucket")
            .setObjectName("obj.bin")
            .setContentGeneration(99L)
            .build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(objectId)
            .setItemType(GcsItemInfo.ItemType.OBJECT)
            .setSize(128L)
            .build();
    GcsFileInfo gcsFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(itemInfo)
            .setUri(URI.create("gs://my-bucket/obj.bin"))
            .setAttributes(ImmutableMap.of())
            .build();

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(gcsFileInfo);

    assertThat(fileInfo.getGenerationId()).isEqualTo(99L);
  }

  @Test
  public void toFileInfo_notFound_returnsNonExistentFileInfo() {
    GcsFileInfo missing = GcsFileInfo.createNotFound(URI.create("gs://my-bucket/missing.txt"));

    FileInfo fileInfo = AnalyticsCoreFileInfoAdapter.toFileInfo(missing);

    assertThat(fileInfo.exists()).isFalse();
    assertThat(fileInfo.getSize()).isEqualTo(-1L);
    assertThat(fileInfo.getPath()).isEqualTo(URI.create("gs://my-bucket/missing.txt"));
  }

  @Test
  public void toFileInfos_convertsAllEntriesInOrder() {
    GcsItemId id1 = GcsItemId.builder().setBucketName("b").setObjectName("a.txt").build();
    GcsItemId id2 = GcsItemId.builder().setBucketName("b").setObjectName("dir/").build();
    GcsFileInfo f1 =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(id1)
                    .setItemType(GcsItemInfo.ItemType.OBJECT)
                    .setSize(10L)
                    .build())
            .setUri(URI.create("gs://b/a.txt"))
            .setAttributes(ImmutableMap.of())
            .build();
    GcsFileInfo f2 =
        GcsFileInfo.builder()
            .setItemInfo(GcsItemInfo.createInferredDirectory(id2))
            .setUri(URI.create("gs://b/dir/"))
            .setAttributes(ImmutableMap.of())
            .build();

    List<FileInfo> infos = AnalyticsCoreFileInfoAdapter.toFileInfos(ImmutableList.of(f1, f2));

    assertThat(infos).hasSize(2);
    assertThat(infos.get(0).getPath()).isEqualTo(URI.create("gs://b/a.txt"));
    assertThat(infos.get(1).getPath()).isEqualTo(URI.create("gs://b/dir/"));
    assertThat(infos.get(1).isInferredDirectory()).isTrue();
  }

  @Test
  public void toFileInfo_nullInput_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> AnalyticsCoreFileInfoAdapter.toFileInfo(null));
    assertThrows(NullPointerException.class, () -> AnalyticsCoreFileInfoAdapter.toFileInfos(null));
  }
}
