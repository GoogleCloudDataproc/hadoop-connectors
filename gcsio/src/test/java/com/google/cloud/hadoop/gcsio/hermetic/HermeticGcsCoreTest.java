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

import static com.google.cloud.hadoop.gcsio.MockGoogleCloudStorageImplFactory.mockedGcsImpl;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.gcsio.CreateObjectOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions.Fadvise;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.hermetic.HermeticGcsStore.StoreException;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.FileAlreadyExistsException;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Vertical-slice tests for {@link HermeticGcsStore} and {@link HermeticHttpTransport}. */
@RunWith(JUnit4.class)
public final class HermeticGcsCoreTest {

  private static final String BUCKET = "hermetic-core-bucket";

  private HermeticGcsStore store;
  private GoogleCloudStorageImpl gcs;

  @Before
  public void setUp() throws IOException {
    store = new HermeticGcsStore();
    store.createBucket(BUCKET);
    GoogleCloudStorageOptions options =
        GoogleCloudStorageOptions.builder()
            .setAppName("hermetic-core-test")
            .setProjectId("test-project")
            .setWriteChannelOptions(
                AsyncWriteChannelOptions.builder().setDirectUploadEnabled(true).build())
            .setReadChannelOptions(
                GoogleCloudStorageReadOptions.builder()
                    .setFadvise(Fadvise.RANDOM)
                    .setMinRangeRequestSize(4)
                    .build())
            .build();
    gcs = mockedGcsImpl(options, new HermeticHttpTransport(store));
  }

  @Test
  public void createWriteReadAndRangeSeek_throughGoogleCloudStorageImpl() throws IOException {
    StorageResourceId id = new StorageResourceId(BUCKET, "dir/hello.txt");
    byte[] payload = "0123456789abcdef".getBytes(UTF_8);

    try (WritableByteChannel writer = gcs.create(id, CreateObjectOptions.DEFAULT_NO_OVERWRITE)) {
      writer.write(ByteBuffer.wrap(payload));
    }

    GoogleCloudStorageItemInfo info = gcs.getItemInfo(id);
    assertThat(info.exists()).isTrue();
    assertThat(info.getSize()).isEqualTo(payload.length);
    assertThat(info.getContentGeneration()).isGreaterThan(0L);

    try (SeekableByteChannel reader = gcs.open(id)) {
      ByteBuffer full = ByteBuffer.allocate(payload.length);
      assertThat(reader.read(full)).isEqualTo(payload.length);
      assertThat(full.array()).isEqualTo(payload);

      reader.position(6);
      ByteBuffer slice = ByteBuffer.allocate(4);
      assertThat(reader.read(slice)).isEqualTo(4);
      assertThat(new String(slice.array(), UTF_8)).isEqualTo("6789");
    }
  }

  @Test
  public void createNoOverwrite_existingObject_throwsFileAlreadyExists() throws IOException {
    StorageResourceId id = new StorageResourceId(BUCKET, "exists.txt");
    gcs.createEmptyObject(id, CreateObjectOptions.DEFAULT_NO_OVERWRITE);

    assertThrows(
        FileAlreadyExistsException.class,
        () -> gcs.create(id, CreateObjectOptions.DEFAULT_NO_OVERWRITE));
  }

  @Test
  public void deleteSingleObject_andNotFoundSemantics() throws IOException {
    StorageResourceId id = new StorageResourceId(BUCKET, "to-delete.txt");
    gcs.createEmptyObject(id);
    assertThat(gcs.getItemInfo(id).exists()).isTrue();

    gcs.deleteObjects(ImmutableList.of(id));

    assertThat(gcs.getItemInfo(id).exists()).isFalse();
    assertThat(gcs.getItemInfo(new StorageResourceId(BUCKET, "never-existed")).exists()).isFalse();
  }

  @Test
  public void createGetAndDeleteBucket_throughGoogleCloudStorageImpl() throws IOException {
    String createdBucket = "hermetic-created-bucket";
    StorageResourceId bucketId = new StorageResourceId(createdBucket);

    gcs.createBucket(createdBucket);
    assertThat(gcs.getItemInfo(bucketId).exists()).isTrue();

    gcs.deleteBuckets(ImmutableList.of(createdBucket));
    assertThat(gcs.getItemInfo(bucketId).exists()).isFalse();
  }

  @Test
  public void unsupportedRouteAndUploadType_failFastWithoutRetry() throws IOException {
    assertThrows(
        UnsupportedOperationException.class, () -> gcs.listObjectInfo(BUCKET, /* prefix= */ null));

    GoogleCloudStorageImpl resumableGcs =
        mockedGcsImpl(
            GoogleCloudStorageOptions.builder()
                .setAppName("hermetic-core-test")
                .setProjectId("test-project")
                .build(),
            new HermeticHttpTransport(store));
    WritableByteChannel channel =
        resumableGcs.create(
            new StorageResourceId(BUCKET, "resumable.txt"), CreateObjectOptions.DEFAULT_OVERWRITE);
    channel.write(ByteBuffer.wrap("data".getBytes(UTF_8)));
    IOException uploadError = assertThrows(IOException.class, channel::close);
    assertThat(uploadError).hasCauseThat().isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void storePreconditionsAndRenamePrefix() {
    HermeticGcsStore.StoredObject first =
        store.putObject(BUCKET, "src/a.txt", "a".getBytes(UTF_8), null, null, null, 0L, null);
    store.putObject(BUCKET, "src/sub/b.txt", "b".getBytes(UTF_8), null, null, null, 0L, null);

    StoreException mismatch =
        assertThrows(
            StoreException.class,
            () ->
                store.deleteObject(
                    BUCKET,
                    "src/a.txt",
                    first.generation() + 99,
                    /* ifMetagenerationMatch= */ null));
    assertThat(mismatch.getStatusCode()).isEqualTo(412);

    int moved = store.renamePrefix(BUCKET, "src/", "dst/");
    assertThat(moved).isEqualTo(2);
    assertThat(store.getObject(BUCKET, "dst/a.txt").contentCopy()).isEqualTo("a".getBytes(UTF_8));
    assertThat(store.getObject(BUCKET, "dst/sub/b.txt").contentCopy())
        .isEqualTo("b".getBytes(UTF_8));
    assertThrows(StoreException.class, () -> store.getObject(BUCKET, "src/a.txt"));
  }
}
