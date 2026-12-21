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

import static com.google.cloud.hadoop.fs.gcs.GhfsStatistic.INVOCATION_LIST_STATUS;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_LIST_FILES_FLAT_ENABLE;
import static com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage.getInMemoryGoogleCloudStorageOptions;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.gcsio.CreateBucketOptions;
import com.google.cloud.hadoop.gcsio.CreateObjectOptions;
import com.google.cloud.hadoop.gcsio.ForwardingGoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.ListObjectOptions;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.util.functional.RemoteIterators;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link GoogleHadoopFileSystem#listFiles(Path, boolean)}. */
@RunWith(JUnit4.class)
public class GoogleHadoopFileSystemListFilesTest {

  private static final String BUCKET = "test-list-files-bucket";
  private static final URI BUCKET_URI = URI.create("gs://" + BUCKET + "/");

  @Test
  public void listFiles_defaultDisabled_usesSuperRecursiveListStatus() throws Exception {
    CountingGcs gcs = new CountingGcs(getInMemoryGoogleCloudStorageOptions());
    try (GoogleHadoopFileSystem fs = createFs(gcs, /* flatListFilesEnabled= */ false)) {
      Path root = new Path(BUCKET_URI + "default_walk");
      Path f1 = new Path(root, "dt=2026-12-10/part-0.parquet");
      Path f2 = new Path(root, "dt=2026-12-11/part-1.parquet");
      writeFile(fs, f1, "a");
      writeFile(fs, f2, "b");
      // Collision: both file and directory child exist on a flat bucket.
      writeRawObject(gcs, "coll/iAmBoth", "file-payload");
      writeRawObject(gcs, "coll/iAmBoth/file", "child-payload");
      gcs.resetCounts();

      List<LocatedFileStatus> results = RemoteIterators.toList(fs.listFiles(root, true));

      assertThat(pathsOf(results)).containsExactly(f1, f2);
      assertThat(gcs.listedDelimiters).doesNotContain(null);
      assertThat(gcs.listedPrefixes.size()).isGreaterThan(1);

      // Default behavior preserves file-wins semantics on direct collision lookup.
      Path colliding = new Path(BUCKET_URI + "coll/iAmBoth");
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(colliding, true))))
          .containsExactly(colliding);
    }
  }

  @Test
  public void listFiles_recursive_nestedPartitions_usesOneFlatListingAndNoGets() throws Exception {
    CountingGcs gcs = new CountingGcs(getInMemoryGoogleCloudStorageOptions());
    try (GoogleHadoopFileSystem fs = createFs(gcs)) {
      Path root = new Path(BUCKET_URI + "out/attempt_0001");
      Path f1 = new Path(root, "dt=2026-12-10/region=us/part-0.parquet");
      Path f2 = new Path(root, "dt=2026-12-10/region=eu/part-1.parquet");
      Path f3 = new Path(root, "dt=2026-12-11/region=us/part-2.parquet");
      Path empty = new Path(root, "dt=2026-12-11/region=us/part-3-empty.parquet");
      writeFile(fs, f1, "alpha");
      writeFile(fs, f2, "beta-123");
      writeFile(fs, f3, "gamma");
      writeFile(fs, empty, "");
      // Must not be listed: a sibling sharing the "attempt_0001" name prefix, and a directory.
      writeFile(fs, new Path(BUCKET_URI + "out/attempt_00010/dt=2026-12-10/x.parquet"), "x");
      fs.mkdirs(new Path(root, "dt=2026-12-11/empty_region"));
      gcs.resetCounts();

      List<LocatedFileStatus> results = RemoteIterators.toList(fs.listFiles(root, true));

      assertThat(gcs.listedPrefixes).containsExactly("out/attempt_0001/");
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);
      TestUtils.verifyDurationMetric(fs.getIOStatistics(), INVOCATION_LIST_STATUS.getSymbol(), 1);
      assertThat(pathsOf(results)).containsExactly(f2, f1, f3, empty).inOrder();
      assertThat(results.get(0).getBlockLocations()).isNotEmpty();
      assertThat(results.get(3).getBlockLocations()).isEmpty();
      for (LocatedFileStatus status : results) {
        FileStatus expected = fs.getFileStatus(status.getPath());
        assertThat(status.isFile()).isTrue();
        assertThat(status.getLen()).isEqualTo(expected.getLen());
        assertThat(status.getBlockSize()).isEqualTo(expected.getBlockSize());
        assertThat(status.getModificationTime()).isEqualTo(expected.getModificationTime());
        assertThat(status.getPermission()).isEqualTo(expected.getPermission());
      }
    }
  }

  @Test
  public void listFiles_recursive_matchesListStatusWalkForStagingAndHiddenDirectories()
      throws Exception {
    try (GoogleHadoopFileSystem fs =
        createFs(new CountingGcs(getInMemoryGoogleCloudStorageOptions()))) {
      Path table = new Path(BUCKET_URI + "table");
      Path staging = new Path(table, ".spark-staging-9f8e7d6c");
      Path attempt = new Path(table, "_temporary/0/_temporary/attempt_20261211_0001_m_000000_0");
      List<Path> files =
          List.of(
              new Path(table, "dt=2026-12-01/part-0.parquet"),
              new Path(table, "_SUCCESS"),
              new Path(table, ".hidden_meta"),
              new Path(table, "part-1.parquet._COPYING_"),
              new Path(staging, "dt=2026-12-01/staged-0.parquet"),
              new Path(staging, ".nested_hidden/a.parquet"),
              new Path(staging, "top_staged.parquet"),
              new Path(attempt, "dt=2026-12-01/part-0.parquet"),
              new Path(attempt, "_metadata"),
              new Path(table, "_delta_log/00000000000000000000.json"));
      for (Path file : files) {
        writeFile(fs, file, file.getName());
      }
      fs.mkdirs(new Path(table, ".spark-staging-empty"));

      for (Path dir : List.of(table, staging, new Path(table, "_temporary"), attempt)) {
        assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(dir, true))))
            .containsExactlyElementsIn(listStatusWalk(fs, dir));
      }
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(table, true))))
          .containsExactlyElementsIn(files);
    }
  }

  @Test
  public void listFiles_recursive_emptyPrefixAndSingleFile_neverFiresSecondList() throws Exception {
    CountingGcs gcs = new CountingGcs(getInMemoryGoogleCloudStorageOptions());
    try (GoogleHadoopFileSystem fs = createFs(gcs)) {
      // Empty bucket root: 1 flat list, 0 GETs (preserves object-only / downscoped credentials).
      gcs.resetCounts();
      assertThat(RemoteIterators.toList(fs.listFiles(new Path(BUCKET_URI), true))).isEmpty();
      assertThat(gcs.listedPrefixes).containsExactly((String) null);
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);

      // Single file: 1 flat list + 1 GET, 0 second list.
      Path file = new Path(BUCKET_URI + "dir/single.parquet");
      writeFile(fs, file, "payload");
      gcs.resetCounts();
      List<LocatedFileStatus> single = RemoteIterators.toList(fs.listFiles(file, true));
      assertThat(pathsOf(single)).containsExactly(file);
      assertThat(single.get(0).getLen()).isEqualTo(7);
      assertThat(single.get(0).getBlockLocations()).isNotEmpty();
      assertThat(gcs.listedPrefixes).containsExactly("dir/single.parquet/");
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(1);

      // Empty explicit directory: includePrefix=true returns empty_dir/ on the 1st list -> 0 GETs.
      Path emptyDir = new Path(BUCKET_URI + "empty_dir");
      fs.mkdirs(emptyDir);
      gcs.resetCounts();
      assertThat(RemoteIterators.toList(fs.listFiles(emptyDir, true))).isEmpty();
      assertThat(gcs.listedPrefixes).containsExactly("empty_dir/");
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);

      // Directory containing only nested directory markers: filtered out in 1 list, 0 GETs.
      Path onlySubdirs = new Path(BUCKET_URI + "only_subdirs");
      fs.mkdirs(new Path(onlySubdirs, "a/b"));
      gcs.resetCounts();
      assertThat(RemoteIterators.toList(fs.listFiles(onlySubdirs, true))).isEmpty();
      assertThat(gcs.listedPrefixes).containsExactly("only_subdirs/");
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);

      // Missing path: 1 flat list + 1 GET, 0 second list, throws FileNotFoundException.
      Path missingPath = new Path(BUCKET_URI + "does/not/exist");
      gcs.resetCounts();
      FileNotFoundException missing =
          assertThrows(FileNotFoundException.class, () -> fs.listFiles(missingPath, true));
      assertThat(missing).hasMessageThat().contains("does/not/exist");
      assertThat(gcs.listedPrefixes).containsExactly("does/not/exist/");
      assertThat(gcs.listedDelimiters).containsExactly((String) null);
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(1);

      // Relative path resolution.
      fs.setWorkingDirectory(new Path(BUCKET_URI + "dir"));
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(new Path("single.parquet"), true))))
          .containsExactly(file);
    }
  }

  @Test
  public void listFiles_recursive_fileAndDirectoryCollision_treatsPathAsDirectoryFirst()
      throws Exception {
    CountingGcs gcs = new CountingGcs(getInMemoryGoogleCloudStorageOptions());
    try (GoogleHadoopFileSystem fs = createFs(gcs)) {
      writeRawObject(gcs, "dir/iAmBoth", "file-content");
      writeRawObject(gcs, "dir/iAmBoth/file", "nested-content");
      gcs.resetCounts();

      // Listing the colliding path directly treats it as a directory (matching S3A / ABFS FNS).
      Path colliding = new Path(BUCKET_URI + "dir/iAmBoth");
      Path child = new Path(BUCKET_URI + "dir/iAmBoth/file");
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(colliding, true))))
          .containsExactly(child);
      assertThat(gcs.listedPrefixes).containsExactly("dir/iAmBoth/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);

      // Listing the parent directory returns both files once each without duplicating or dropping.
      gcs.resetCounts();
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(new Path(BUCKET_URI + "dir"), true))))
          .containsExactly(colliding, child)
          .inOrder();
      assertThat(gcs.listedPrefixes).containsExactly("dir/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);
    }
  }

  @Test
  public void listFiles_nonRecursive_listsOnlyDirectChildren() throws Exception {
    try (GoogleHadoopFileSystem fs =
        createFs(new CountingGcs(getInMemoryGoogleCloudStorageOptions()))) {
      Path dir = new Path(BUCKET_URI + "nonrec");
      Path top = new Path(dir, "top.parquet");
      writeFile(fs, top, "top");
      writeFile(fs, new Path(dir, "sub/nested.parquet"), "nested");

      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(dir, false)))).containsExactly(top);
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(top, false)))).containsExactly(top);
      Path missingNonRec = new Path(BUCKET_URI + "nonrec_missing");
      assertThrows(FileNotFoundException.class, () -> fs.listFiles(missingNonRec, false));
    }
  }

  @Test
  public void listFiles_recursive_specialCharacters_roundTripAndOpen() throws Exception {
    try (GoogleHadoopFileSystem fs =
        createFs(new CountingGcs(getInMemoryGoogleCloudStorageOptions()))) {
      Path root = new Path("gs", BUCKET, "/p=a:b/q=x#y 1");
      Path file = new Path("gs", BUCKET, "/p=a:b/q=x#y 1/r=100%/part%3A0 1.parquet");
      writeFile(fs, file, "special-content");

      List<LocatedFileStatus> results = RemoteIterators.toList(fs.listFiles(root, true));

      assertThat(pathsOf(results)).containsExactly(fs.getFileStatus(file).getPath());
      try (FSDataInputStream in = fs.open(results.get(0).getPath())) {
        assertThat(new String(in.readAllBytes(), UTF_8)).isEqualTo("special-content");
      }
    }
  }

  @Test
  public void listFiles_errors_areThrown() throws Exception {
    CountingGcs gcs = new CountingGcs(getInMemoryGoogleCloudStorageOptions());
    GoogleHadoopFileSystem fs = createFs(gcs);
    Path dir = new Path(BUCKET_URI + "errors");
    writeFile(fs, new Path(dir, "f1.parquet"), "1");
    gcs.resetCounts();

    Path otherBucketDir = new Path("gs://other-bucket/dir");
    assertThrows(IllegalArgumentException.class, () -> fs.listFiles(null, true));
    assertThrows(IllegalArgumentException.class, () -> fs.listFiles(otherBucketDir, true));
    assertThat(gcs.listedPrefixes).isEmpty();

    gcs.failListing = true;
    IOException listError = assertThrows(IOException.class, () -> fs.listFiles(dir, true));
    assertThat(listError).hasMessageThat().contains("simulated list failure");
    assertThat(
            fs.getIOStatistics().counters().get(INVOCATION_LIST_STATUS.getSymbol() + ".failures"))
        .isEqualTo(1L);
    gcs.failListing = false;

    // An object name with a ".." segment cannot be converted to a Hadoop path.
    writeRawObject(gcs, "dotdir/bad/../evil.parquet", "x");
    RemoteIterator<LocatedFileStatus> dotIterator =
        fs.listFiles(new Path(BUCKET_URI + "dotdir"), true);
    assertThrows(IOException.class, () -> RemoteIterators.toList(dotIterator));

    fs.close();
    assertThrows(IOException.class, () -> fs.listFiles(dir, true));
    assertThrows(IOException.class, () -> fs.listFiles(dir, false));
  }

  @Test
  public void listFiles_recursive_onHnsBucket() throws Exception {
    HnsGcs gcs =
        new HnsGcs(
            getInMemoryGoogleCloudStorageOptions().toBuilder()
                .setHnOptimizationEnabled(true)
                .build());
    try (GoogleHadoopFileSystem fs = createFs(gcs)) {
      Path dir = new Path(BUCKET_URI + "hns_dir");
      Path f1 = new Path(dir, "p=1/part-0.parquet");
      Path f2 = new Path(dir, "p=2/part-1.parquet");
      writeFile(fs, f1, "1");
      writeFile(fs, f2, "2");
      gcs.addFolder("empty_hns_folder/");
      gcs.resetCounts();

      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(dir, true))))
          .containsExactly(f1, f2)
          .inOrder();
      assertThat(gcs.listedPrefixes).containsExactly("hns_dir/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(0);
      assertThat(gcs.getFolderInfoCalls.get()).isEqualTo(0);

      // Single file on HNS: 1 flat list + 1 GET, 0 getFolderInfo, 0 second list.
      gcs.resetCounts();
      assertThat(pathsOf(RemoteIterators.toList(fs.listFiles(f1, true)))).containsExactly(f1);
      assertThat(gcs.listedPrefixes).containsExactly("hns_dir/p=1/part-0.parquet/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(1);
      assertThat(gcs.getFolderInfoCalls.get()).isEqualTo(0);

      // Empty HNS folder: 1 flat list + 1 GET + 1 getFolderInfo, 0 second list.
      gcs.resetCounts();
      assertThat(
              RemoteIterators.toList(fs.listFiles(new Path(BUCKET_URI + "empty_hns_folder"), true)))
          .isEmpty();
      assertThat(gcs.listedPrefixes).containsExactly("empty_hns_folder/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(1);
      assertThat(gcs.getFolderInfoCalls.get()).isEqualTo(1);

      // Missing HNS folder: 1 flat list + 1 GET + 1 getFolderInfo, 0 second list -> FNFE.
      Path missingHns = new Path(BUCKET_URI + "missing_hns_folder");
      gcs.resetCounts();
      assertThrows(FileNotFoundException.class, () -> fs.listFiles(missingHns, true));
      assertThat(gcs.listedPrefixes).containsExactly("missing_hns_folder/");
      assertThat(gcs.getItemInfoCalls.get()).isEqualTo(1);
      assertThat(gcs.getFolderInfoCalls.get()).isEqualTo(1);
    }

    // Flat bucket with HNS optimization enabled does not call getFolderInfo.
    CountingGcs flatWithHnsOpt =
        new CountingGcs(
            getInMemoryGoogleCloudStorageOptions().toBuilder()
                .setHnOptimizationEnabled(true)
                .build());
    try (GoogleHadoopFileSystem fs = createFs(flatWithHnsOpt)) {
      Path missing = new Path(BUCKET_URI + "missing_flat");
      assertThrows(FileNotFoundException.class, () -> fs.listFiles(missing, true));
      assertThat(flatWithHnsOpt.getFolderInfoCalls.get()).isEqualTo(0);
    }

    // HNS bucket with hnBucketRenameEnabled=false skips getFolderInfo.
    HnsGcs hnsRenameDisabled =
        new HnsGcs(
            getInMemoryGoogleCloudStorageOptions().toBuilder()
                .setHnBucketRenameEnabled(false)
                .setHnOptimizationEnabled(true)
                .build());
    hnsRenameDisabled.addFolder("empty_hns_folder/");
    try (GoogleHadoopFileSystem fs = createFs(hnsRenameDisabled)) {
      Path folder = new Path(BUCKET_URI + "empty_hns_folder");
      assertThrows(FileNotFoundException.class, () -> fs.listFiles(folder, true));
      assertThat(hnsRenameDisabled.getFolderInfoCalls.get()).isEqualTo(0);
    }
  }

  private static List<Path> listStatusWalk(GoogleHadoopFileSystem fs, Path dir) throws IOException {
    List<Path> files = new ArrayList<>();
    for (FileStatus status : fs.listStatus(dir)) {
      if (status.isDirectory()) {
        files.addAll(listStatusWalk(fs, status.getPath()));
      } else {
        files.add(status.getPath());
      }
    }
    return files;
  }

  private static GoogleHadoopFileSystem createFs(GoogleCloudStorage gcs) throws IOException {
    return createFs(gcs, /* flatListFilesEnabled= */ true);
  }

  private static GoogleHadoopFileSystem createFs(
      GoogleCloudStorage gcs, boolean flatListFilesEnabled) throws IOException {
    gcs.createBucket(BUCKET, CreateBucketOptions.DEFAULT);
    GoogleCloudStorageFileSystem gcsFs =
        new GoogleCloudStorageFileSystemImpl(
            gcs,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(gcs.getOptions())
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(gcsFs);
    Configuration config = new Configuration();
    if (flatListFilesEnabled) {
      config.setBoolean(GCS_LIST_FILES_FLAT_ENABLE.getKey(), true);
    }
    fs.initialize(BUCKET_URI, config);
    return fs;
  }

  private static void writeFile(GoogleHadoopFileSystem fs, Path path, String content)
      throws IOException {
    try (FSDataOutputStream out = fs.create(path)) {
      out.write(content.getBytes(UTF_8));
    }
  }

  private static void writeRawObject(GoogleCloudStorage gcs, String objectName, String content)
      throws IOException {
    StorageResourceId id = new StorageResourceId(BUCKET, objectName);
    try (WritableByteChannel channel = gcs.create(id, CreateObjectOptions.DEFAULT_OVERWRITE)) {
      channel.write(ByteBuffer.wrap(content.getBytes(UTF_8)));
    }
  }

  private static List<Path> pathsOf(List<LocatedFileStatus> statuses) {
    List<Path> paths = new ArrayList<>(statuses.size());
    for (LocatedFileStatus status : statuses) {
      paths.add(status.getPath());
    }
    return paths;
  }

  /** Records all object listings and metadata lookups that reach GCS. */
  private static class CountingGcs extends ForwardingGoogleCloudStorage {
    final List<String> listedPrefixes = new ArrayList<>();
    final List<String> listedDelimiters = new ArrayList<>();
    final AtomicInteger getItemInfoCalls = new AtomicInteger();
    final AtomicInteger getFolderInfoCalls = new AtomicInteger();
    boolean failListing;

    CountingGcs(GoogleCloudStorageOptions options) {
      super(new InMemoryGoogleCloudStorage(options));
    }

    void resetCounts() {
      listedPrefixes.clear();
      listedDelimiters.clear();
      getItemInfoCalls.set(0);
      getFolderInfoCalls.set(0);
    }

    @Override
    public List<GoogleCloudStorageItemInfo> listObjectInfo(
        String bucketName, String objectNamePrefix, ListObjectOptions listOptions)
        throws IOException {
      if (failListing) {
        throw new IOException("simulated list failure");
      }
      listedPrefixes.add(objectNamePrefix);
      listedDelimiters.add(listOptions.getDelimiter());
      return super.listObjectInfo(bucketName, objectNamePrefix, listOptions);
    }

    @Override
    public GoogleCloudStorageItemInfo getItemInfo(StorageResourceId resourceId) throws IOException {
      getItemInfoCalls.incrementAndGet();
      return super.getItemInfo(resourceId);
    }

    @Override
    public GoogleCloudStorageItemInfo getFolderInfo(StorageResourceId resourceId)
        throws IOException {
      getFolderInfoCalls.incrementAndGet();
      return super.getFolderInfo(resourceId);
    }
  }

  /** A bucket with hierarchical namespace, whose folders exist without objects. */
  private static final class HnsGcs extends CountingGcs {
    private final Set<String> folders = new HashSet<>();

    HnsGcs(GoogleCloudStorageOptions options) {
      super(options);
    }

    void addFolder(String folderName) {
      folders.add(folderName);
    }

    @Override
    public boolean isHnBucket(URI src) {
      return true;
    }

    @Override
    public GoogleCloudStorageItemInfo getFolderInfo(StorageResourceId resourceId) {
      getFolderInfoCalls.incrementAndGet();
      return folders.contains(resourceId.getObjectName())
          ? GoogleCloudStorageItemInfo.createInferredDirectory(resourceId)
          : GoogleCloudStorageItemInfo.createNotFound(resourceId);
    }
  }
}
