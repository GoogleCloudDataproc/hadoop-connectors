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

import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_ANALYTICS_CORE_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_ANALYTICS_CORE_WRITE_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_FILE_CHECKSUM_TYPE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_HIERARCHICAL_NAMESPACE_ENABLE;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GcsFileChecksumType;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GlobAlgorithm;
import com.google.cloud.hadoop.gcsio.CreateBucketOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemIntegrationHelper;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.TestBucketHelper;
import com.google.cloud.hadoop.gcsio.testing.TestConfiguration;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * Live integration tests for {@link GoogleHadoopFileSystem} with {@code
 * fs.gs.analytics.core.directory.operations.enable=true} against both a flat GCS bucket and a
 * Hierarchical Namespace (HNS) GCS bucket.
 */
@RunWith(Parameterized.class)
public class GoogleHadoopFileSystemAnalyticsCoreDirectoryOpsIntegrationTest {

  private static final TestBucketHelper BUCKET_HELPER =
      new TestBucketHelper("dataproc-gcs-ac-dirops");

  private static GoogleCloudStorageFileSystem adminGcsFs;
  private static String flatBucketName;
  private static String hnsBucketName;

  @Parameter public boolean hnsEnabled;

  @Parameters(name = "hnsEnabled={0}")
  public static Iterable<Object[]> parameters() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  private GoogleHadoopFileSystem ghfs;
  private Path testRoot;

  @BeforeClass
  public static void beforeClass() throws Exception {
    String projectId = TestConfiguration.getInstance().getProjectId();
    adminGcsFs = GoogleCloudStorageFileSystemIntegrationHelper.createGcsFs(projectId);
    flatBucketName = BUCKET_HELPER.getUniqueBucketName("flat");
    hnsBucketName = BUCKET_HELPER.getUniqueBucketName("hns");

    adminGcsFs.getGcs().createBucket(flatBucketName);
    adminGcsFs
        .getGcs()
        .createBucket(
            hnsBucketName,
            CreateBucketOptions.builder().setHierarchicalNamespaceEnabled(true).build());
  }

  @AfterClass
  public static void afterClass() {
    if (adminGcsFs == null) {
      return;
    }
    try {
      deleteBucketQuietly(flatBucketName);
      deleteBucketQuietly(hnsBucketName);
    } finally {
      adminGcsFs.close();
    }
  }

  private static void deleteBucketQuietly(String bucketName) {
    if (bucketName == null) {
      return;
    }
    try {
      adminGcsFs.delete(URI.create("gs://" + bucketName + "/"), /* recursive= */ true);
    } catch (Exception ignored) {
      // Best-effort cleanup of temporary integration test buckets.
    }
  }

  @Before
  public void setUp() throws Exception {
    URI bucketUri = getBucketUri();
    ghfs = GoogleHadoopFileSystemIntegrationHelper.createGhfs(bucketUri, getDirectoryOpsConfig());
    testRoot = new Path(bucketUri.toString() + "it-" + UUID.randomUUID());
  }

  @After
  public void tearDown() throws Exception {
    try {
      if (ghfs != null && testRoot != null) {
        ghfs.delete(testRoot, /* recursive= */ true);
      }
    } finally {
      if (ghfs != null) {
        ghfs.close();
      }
    }
  }

  private URI getBucketUri() {
    return URI.create("gs://" + (hnsEnabled ? hnsBucketName : flatBucketName) + "/");
  }

  private Configuration getDirectoryOpsConfig() {
    Configuration config = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
    config.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), true);
    config.setBoolean(GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(), true);
    return config;
  }

  private static void writeText(GoogleHadoopFileSystem fs, Path path, String content)
      throws IOException {
    try (FSDataOutputStream out = fs.create(path, /* overwrite= */ true)) {
      out.write(content.getBytes(UTF_8));
    }
  }

  private static String readText(GoogleHadoopFileSystem fs, Path path) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (FSDataInputStream in = fs.open(path)) {
      byte[] buf = new byte[4096];
      int n;
      while ((n = in.read(buf)) >= 0) {
        baos.write(buf, 0, n);
      }
    }
    return baos.toString(UTF_8);
  }

  @Test
  public void bucketType_matchesExpectedHnsModeAndRoutesViaAnalyticsCore() throws Exception {
    assertThat(ghfs.useAnalyticsCoreDirectoryOps()).isTrue();
    assertThat(ghfs.globAlgorithm).isEqualTo(GlobAlgorithm.DEFAULT);
    assertThat(ghfs.getGcsFs().getGcs().isHnBucket(getBucketUri())).isEqualTo(hnsEnabled);
  }

  @Test
  public void mkdirs_getFileStatus_getFileStatusWithHint_and_listStatus() throws Exception {
    Path nestedEmptyDir = new Path(testRoot, "nested/empty");
    Path siblingFile = new Path(testRoot, "nested/data.txt");
    Path missingPath = new Path(testRoot, "nested/does-not-exist");

    assertThat(ghfs.mkdirs(nestedEmptyDir)).isTrue();
    writeText(ghfs, siblingFile, "hello-analytics-dir-ops");

    FileStatus emptyDirStatus = ghfs.getFileStatus(nestedEmptyDir);
    assertThat(emptyDirStatus.isDirectory()).isTrue();

    FileStatus fileStatus = ghfs.getFileStatus(siblingFile);
    assertThat(fileStatus.isFile()).isTrue();
    assertThat(fileStatus.getLen()).isEqualTo("hello-analytics-dir-ops".length());
    assertThat(((GoogleHadoopFileStatus) fileStatus).getFileInfo().getGenerationId())
        .isGreaterThan(0L);

    // FILE hint resolves an object directly, falls back to directory for dirs, and handles root.
    Configuration fileHint = new Configuration(/* loadDefaults= */ false);
    fileHint.set(GoogleHadoopFileSystem.GETFILESTATUS_FILETYPE_HINT, "file");
    assertThat(ghfs.getFileStatusWithHint(siblingFile, fileHint).isFile()).isTrue();
    assertThat(ghfs.getFileStatusWithHint(nestedEmptyDir, fileHint).isDirectory()).isTrue();
    assertThat(ghfs.getFileStatusWithHint(new Path(getBucketUri()), fileHint).isDirectory())
        .isTrue();

    FileStatus[] listed = ghfs.listStatus(new Path(testRoot, "nested"));
    List<String> names =
        Arrays.stream(listed).map(s -> s.getPath().getName()).sorted().collect(Collectors.toList());
    assertThat(names).containsExactly("data.txt", "empty").inOrder();

    assertThrows(FileNotFoundException.class, () -> ghfs.getFileStatus(missingPath));
  }

  @Test
  public void rename_fileAndDirectory_exactTarget_moveIntoExistingDir_and_semanticFailures()
      throws Exception {
    // 1. Single file rename.
    Path srcFile = new Path(testRoot, "file-src.txt");
    Path dstFile = new Path(testRoot, "file-dst.txt");
    writeText(ghfs, srcFile, "payload-1");
    assertThat(ghfs.rename(srcFile, dstFile)).isTrue();
    assertThat(ghfs.exists(srcFile)).isFalse();
    assertThat(readText(ghfs, dstFile)).isEqualTo("payload-1");

    // 2. Directory rename to missing destination (exact target, atomic RenameFolder on HNS).
    Path srcDir = new Path(testRoot, "dir-src");
    Path srcNestedEmpty = new Path(srcDir, "empty-sub");
    Path srcNestedFile = new Path(srcDir, "sub/item.txt");
    assertThat(ghfs.mkdirs(srcNestedEmpty)).isTrue();
    writeText(ghfs, srcNestedFile, "nested-payload");

    Path exactDstDir = new Path(testRoot, "dir-exact-dst");
    assertThat(ghfs.rename(srcDir, exactDstDir)).isTrue();
    assertThat(ghfs.exists(srcDir)).isFalse();
    assertThat(ghfs.getFileStatus(new Path(exactDstDir, "empty-sub")).isDirectory()).isTrue();
    assertThat(readText(ghfs, new Path(exactDstDir, "sub/item.txt"))).isEqualTo("nested-payload");

    // 3. Directory rename into an existing destination directory (Hadoop move-into-dir semantics).
    Path existingParent = new Path(testRoot, "existing-parent");
    assertThat(ghfs.mkdirs(existingParent)).isTrue();
    assertThat(ghfs.rename(exactDstDir, existingParent)).isTrue();
    assertThat(ghfs.exists(exactDstDir)).isFalse();
    Path movedDir = new Path(existingParent, "dir-exact-dst");
    assertThat(ghfs.getFileStatus(new Path(movedDir, "empty-sub")).isDirectory()).isTrue();
    assertThat(readText(ghfs, new Path(movedDir, "sub/item.txt"))).isEqualTo("nested-payload");

    // 4. Semantic failures must return false rather than throwing.
    assertThat(ghfs.rename(new Path(testRoot, "missing-src"), new Path(testRoot, "any-dst")))
        .isFalse();
    Path otherFile = new Path(testRoot, "other.txt");
    writeText(ghfs, otherFile, "other");
    assertThat(ghfs.rename(otherFile, dstFile)).isFalse();
    assertThat(ghfs.rename(movedDir, movedDir)).isFalse();
    assertThat(ghfs.rename(movedDir, new Path(movedDir, "child-dst"))).isFalse();
  }

  @Test
  public void delete_nonRecursiveAndRecursive_and_missingReturnsFalse() throws Exception {
    Path dir = new Path(testRoot, "del-tree");
    Path emptySub = new Path(dir, "empty-sub");
    Path childFile = new Path(dir, "child.txt");
    assertThat(ghfs.mkdirs(emptySub)).isTrue();
    writeText(ghfs, childFile, "to-delete");

    // Non-recursive delete of a non-empty directory must fail.
    assertThrows(IOException.class, () -> ghfs.delete(dir, /* recursive= */ false));

    // Delete single file, then deleting the same missing path returns false.
    assertThat(ghfs.delete(childFile, /* recursive= */ false)).isTrue();
    assertThat(ghfs.delete(childFile, /* recursive= */ false)).isFalse();

    // Recursive delete removes the directory tree (including empty subdirectories).
    assertThat(ghfs.delete(dir, /* recursive= */ true)).isTrue();
    assertThat(ghfs.exists(dir)).isFalse();
    assertThat(ghfs.exists(emptySub)).isFalse();
  }

  @Test
  public void createNonRecursive_and_createOverwriteDirectoryConflict_legacyAndAnalyticsCoreWrite()
      throws Exception {
    Path missingParentFile = new Path(testRoot, "no-such-parent/file.txt");
    assertThrows(
        FileNotFoundException.class,
        () ->
            ghfs.createNonRecursive(
                missingParentFile,
                FsPermission.getFileDefault(),
                EnumSet.of(CreateFlag.CREATE),
                1024,
                (short) 1,
                1024,
                null));

    Path existingDir = new Path(testRoot, "existing-empty-dir");
    assertThat(ghfs.mkdirs(existingDir)).isTrue();

    Path validChild = new Path(existingDir, "created.txt");
    try (FSDataOutputStream out =
        ghfs.createNonRecursive(
            validChild,
            FsPermission.getFileDefault(),
            EnumSet.of(CreateFlag.CREATE),
            1024,
            (short) 1,
            1024,
            null)) {
      out.write("ok".getBytes(UTF_8));
    }
    assertThat(readText(ghfs, validChild)).isEqualTo("ok");

    // Legacy write + Analytics Core dir ops rejects create(existingEmptyDir, overwrite=true).
    Path emptyConflictDir = new Path(testRoot, "conflict-empty-dir");
    assertThat(ghfs.mkdirs(emptyConflictDir)).isTrue();
    assertThrows(
        FileAlreadyExistsException.class,
        () -> ghfs.create(emptyConflictDir, /* overwrite= */ true));

    // Analytics Core write + Analytics Core dir ops ALSO rejects create(existingEmptyDir, true).
    Configuration writeAndDirOps = getDirectoryOpsConfig();
    writeAndDirOps.setBoolean(GCS_ANALYTICS_CORE_ENABLE.getKey(), true);
    writeAndDirOps.setBoolean(GCS_ANALYTICS_CORE_WRITE_ENABLE.getKey(), true);
    try (GoogleHadoopFileSystem acWriteGhfs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), writeAndDirOps)) {
      assertThrows(
          FileAlreadyExistsException.class,
          () -> acWriteGhfs.create(emptyConflictDir, /* overwrite= */ true));
    }
  }

  @Test
  public void getFileChecksum_and_globStatus_routeThroughAnalyticsCore() throws Exception {
    Path globDir = new Path(testRoot, "glob");
    Path txtA = new Path(globDir, "a.txt");
    Path txtB = new Path(globDir, "b.txt");
    Path csvC = new Path(globDir, "c.csv");
    writeText(ghfs, txtA, "alpha");
    writeText(ghfs, txtB, "beta");
    writeText(ghfs, csvC, "gamma");

    FileStatus[] matched = ghfs.globStatus(new Path(globDir, "*.txt"));
    List<String> matchedNames =
        Arrays.stream(matched)
            .map(s -> s.getPath().getName())
            .sorted()
            .collect(Collectors.toList());
    assertThat(matchedNames).containsExactly("a.txt", "b.txt").inOrder();

    Configuration md5Conf = getDirectoryOpsConfig();
    md5Conf.setEnum(GCS_FILE_CHECKSUM_TYPE.getKey(), GcsFileChecksumType.MD5);
    try (GoogleHadoopFileSystem md5Fs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), md5Conf)) {
      FileChecksum md5 = md5Fs.getFileChecksum(txtA);
      assertThat(md5).isNotNull();
      assertThat(md5.getAlgorithmName()).isEqualTo("MD5");
      assertThat(md5.getLength()).isEqualTo(16);
    }

    Configuration crcConf = getDirectoryOpsConfig();
    crcConf.setEnum(GCS_FILE_CHECKSUM_TYPE.getKey(), GcsFileChecksumType.CRC32C);
    try (GoogleHadoopFileSystem crcFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), crcConf)) {
      FileChecksum crc = crcFs.getFileChecksum(txtA);
      assertThat(crc).isNotNull();
      assertThat(crc.getAlgorithmName()).isEqualTo("COMPOSITE-CRC32C");
      assertThat(crc.getLength()).isEqualTo(4);
    }
  }
}
