/*
 * Copyright 2014 Google Inc.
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

import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo.ROOT_INFO;
import static com.google.common.truth.Truth.assertThat;

import com.google.common.collect.ImmutableMap;
import com.google.common.testing.EqualsTester;
import com.google.common.truth.Correspondence;
import com.google.storage.control.v2.Folder;
import java.net.URI;
import java.util.Arrays;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class FileInfoTest {

  @Test
  public void fromItemInfo() throws Exception {
    GoogleCloudStorageItemInfo itemInfo =
        GoogleCloudStorageItemInfo.createObject(
            new StorageResourceId("foo-test-bucket", "bar/test/object"),
            /* creationTime= */ 10L,
            /* modificationTime= */ 15L,
            /* size= */ 200L,
            "text/plain",
            /* contentEncoding= */ "lzma",
            /* metadata= */ ImmutableMap.of("foo-meta", new byte[] {5, 66, 56}),
            /* contentGeneration= */ 312432L,
            /* metaGeneration= */ 2L,
            /* verificationAttributes= */ null);

    FileInfo fileInfo = FileInfo.fromItemInfo(itemInfo);

    assertThat(fileInfo.getPath()).isEqualTo(new URI("gs://foo-test-bucket/bar/test/object"));
    assertThat(fileInfo.getCreationTime()).isEqualTo(10L);
    assertThat(fileInfo.getModificationTime()).isEqualTo(15L);
    assertThat(fileInfo.getSize()).isEqualTo(200);
    assertThat(fileInfo.getAttributes())
        .<byte[], byte[]>comparingValuesUsing(Correspondence.from(Arrays::equals, "Arrays.equals"))
        .containsExactly("foo-meta", new byte[] {5, 66, 56});
    assertThat(fileInfo.getItemInfo()).isEqualTo(itemInfo);
  }

  private static GoogleCloudStorageItemInfo objectInfo(
      StorageResourceId id, long contentGeneration) {
    return GoogleCloudStorageItemInfo.createObject(
        id,
        /* creationTime= */ 10L,
        /* modificationTime= */ 15L,
        /* size= */ 200L,
        "text/plain",
        /* contentEncoding= */ null,
        /* metadata= */ null,
        contentGeneration,
        /* metaGeneration= */ 2L,
        /* verificationAttributes= */ null);
  }

  @Test
  public void getGenerationId_returnsContentGenerationWhenPositive() {
    FileInfo fileInfo =
        FileInfo.fromItemInfo(
            objectInfo(new StorageResourceId("foo-test-bucket", "bar/test/object"), 312432L));
    assertThat(fileInfo.getGenerationId()).isEqualTo(312432L);

    FileInfo fileInfoWithZeroResourceGen =
        FileInfo.fromItemInfo(
            objectInfo(
                new StorageResourceId("foo-test-bucket", "bar/test/object", /* generationId= */ 0L),
                312432L));
    assertThat(fileInfoWithZeroResourceGen.getGenerationId()).isEqualTo(312432L);

    FileInfo fileInfoWithExplicitResourceGen =
        FileInfo.fromItemInfo(
            objectInfo(
                new StorageResourceId(
                    "foo-test-bucket", "bar/test/object", /* generationId= */ 99L),
                312432L));
    assertThat(fileInfoWithExplicitResourceGen.getGenerationId()).isEqualTo(312432L);
  }

  @Test
  public void getGenerationId_returnsUnknownWhenContentGenerationIsZero() {
    StorageResourceId objectId = new StorageResourceId("foo-test-bucket", "bar/test/object");
    StorageResourceId dirId = new StorageResourceId("foo-test-bucket", "bar/dir/");
    StorageResourceId bucketId = new StorageResourceId("foo-test-bucket");

    assertThat(
            FileInfo.fromItemInfo(GoogleCloudStorageItemInfo.createNotFound(objectId))
                .getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(
            FileInfo.fromItemInfo(GoogleCloudStorageItemInfo.createInferredDirectory(dirId))
                .getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(
            FileInfo.fromItemInfo(
                    GoogleCloudStorageItemInfo.createFolder(
                        dirId, Folder.newBuilder().setMetageneration(3L).build()))
                .getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(
            FileInfo.fromItemInfo(
                    GoogleCloudStorageItemInfo.createBucket(
                        bucketId,
                        /* creationTime= */ 10L,
                        /* modificationTime= */ 15L,
                        "US",
                        "STANDARD"))
                .getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(FileInfo.ROOT_INFO.getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
    assertThat(FileInfo.fromItemInfo(objectInfo(objectId, 0L)).getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
  }

  @Test
  public void getGenerationId_fallsBackToResourceIdWhenContentGenerationIsNotPositive() {
    StorageResourceId explicitResourceGenId =
        new StorageResourceId("foo-test-bucket", "bar/test/object", /* generationId= */ 99L);
    assertThat(FileInfo.fromItemInfo(objectInfo(explicitResourceGenId, 0L)).getGenerationId())
        .isEqualTo(99L);
    assertThat(FileInfo.fromItemInfo(objectInfo(explicitResourceGenId, -1L)).getGenerationId())
        .isEqualTo(99L);

    StorageResourceId unsetResourceGenId =
        new StorageResourceId("foo-test-bucket", "bar/test/object");
    assertThat(FileInfo.fromItemInfo(objectInfo(unsetResourceGenId, -1L)).getGenerationId())
        .isEqualTo(StorageResourceId.UNKNOWN_GENERATION_ID);
  }

  @Test
  public void testEquals() {
    StorageResourceId testObject = StorageResourceId.fromStringPath("gs://test-bucket/dir/object");
    new EqualsTester()
        .addEqualityGroup(FileInfo.fromItemInfo(ROOT_INFO), FileInfo.fromItemInfo(ROOT_INFO))
        .addEqualityGroup(
            FileInfo.fromItemInfo(
                GoogleCloudStorageItemInfo.createObject(
                    testObject,
                    /* creationTime= */ 100,
                    /* modificationTime= */ 1000,
                    /* size= */ 324,
                    /* contentType= */ "text",
                    /* contentEncoding */ "gzip",
                    /* metadata */ ImmutableMap.of("mkey", new byte[] {1, 6}),
                    /* contentGeneration= */ 122,
                    /* metaGeneration= */ 3,
                    /* verificationAttributes= */ null)))
        .addEqualityGroup(
            FileInfo.fromItemInfo(
                GoogleCloudStorageItemInfo.createObject(
                    testObject,
                    /* creationTime= */ 100,
                    /* modificationTime= */ 1000,
                    /* size= */ 324,
                    /* contentType= */ "text",
                    /* contentEncoding */ "gzip",
                    /* metadata */ ImmutableMap.of("mky", new byte[] {1, 6}),
                    /* contentGeneration= */ 122,
                    /* metaGeneration= */ 3,
                    /* verificationAttributes= */ null)),
            FileInfo.fromItemInfo(
                GoogleCloudStorageItemInfo.createObject(
                    testObject,
                    /* creationTime= */ 100,
                    /* modificationTime= */ 1000,
                    /* size= */ 324,
                    /* contentType= */ "text",
                    /* contentEncoding */ "gzip",
                    /* metadata */ ImmutableMap.of("mky", new byte[] {1, 6}),
                    /* contentGeneration= */ 122,
                    /* metaGeneration= */ 3,
                    /* verificationAttributes= */ null)))
        .testEquals();
  }
}
