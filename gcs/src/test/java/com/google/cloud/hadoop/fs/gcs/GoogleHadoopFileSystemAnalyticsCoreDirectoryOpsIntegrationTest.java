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
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_BATCH_THREADS;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CONFIG_PREFIX;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CREATE_ITEMS_CONFLICT_CHECK_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CREATE_ITEMS_CONFLICT_CHECK_STAGING_SKIP_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_FILE_CHECKSUM_TYPE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_GRPC_WRITE_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_HIERARCHICAL_NAMESPACE_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_HNS_OPTIMIZATION_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_INPUT_STREAM_SUPPORT_GZIP_ENCODING_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_MARKER_FILE_PATTERN;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_MAX_REQUESTS_PER_BATCH;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_OPERATION_BIDI_API_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_PERFORMANCE_CACHE_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_REPAIR_IMPLICIT_DIRECTORIES_ENABLE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_STATUS_PARALLEL_ENABLE;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageStatistics.GCS_API_REQUEST_COUNT;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageStatistics.GCS_LIST_DIR_REQUEST;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageStatistics.GCS_LIST_FILE_REQUEST;
import static com.google.cloud.hadoop.gcsio.GoogleCloudStorageStatistics.GCS_METADATA_REQUEST;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.google.cloud.gcs.analyticscore.client.GcsClientOptions.Protocol;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemImpl;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GcsFileChecksumType;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GlobAlgorithm;
import com.google.cloud.hadoop.gcsio.CreateBucketOptions;
import com.google.cloud.hadoop.gcsio.CreateObjectOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemIntegrationHelper;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.hadoop.gcsio.MethodOutcome;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.TestBucketHelper;
import com.google.cloud.hadoop.gcsio.testing.TestConfiguration;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageStatistics;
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
 * Live integration tests for {@link GoogleHadoopFileSystem} and {@link GoogleHadoopFS} with {@code
 * fs.gs.analytics.core.directory.operations.enable=true} against both a flat regional GCS bucket
 * and a Hierarchical Namespace (HNS) regional GCS bucket.
 */
@RunWith(Parameterized.class)
public class GoogleHadoopFileSystemAnalyticsCoreDirectoryOpsIntegrationTest {

  private static final String TEST_REGION = "us-central1";
  private static final int BUCKET_CREATE_MAX_ATTEMPTS = 5;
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
    flatBucketName = createTestBucket("flat", /* enableHns= */ false);
    hnsBucketName = createTestBucket("hns", /* enableHns= */ true);
  }

  @AfterClass
  public static void afterClass() throws Exception {
    if (adminGcsFs == null) {
      return;
    }
    List<Exception> cleanupErrors = new ArrayList<>();
    try {
      deleteBucketCollectingErrors(flatBucketName, cleanupErrors);
      deleteBucketCollectingErrors(hnsBucketName, cleanupErrors);
    } finally {
      adminGcsFs.close();
    }
    if (!cleanupErrors.isEmpty()) {
      IOException failure =
          new IOException("Failed to clean up one or more integration test buckets");
      cleanupErrors.forEach(failure::addSuppressed);
      throw failure;
    }
  }

  private static String createTestBucket(String suffix, boolean enableHns) throws Exception {
    String bucketName = BUCKET_HELPER.getUniqueBucketName(suffix);
    CreateBucketOptions options =
        CreateBucketOptions.builder()
            .setLocation(TEST_REGION)
            .setHierarchicalNamespaceEnabled(enableHns)
            .build();
    IOException lastError = null;
    for (int attempt = 1; attempt <= BUCKET_CREATE_MAX_ATTEMPTS; attempt++) {
      try {
        adminGcsFs.getGcs().createBucket(bucketName, options);
        return bucketName;
      } catch (IOException e) {
        lastError = e;
        if (attempt < BUCKET_CREATE_MAX_ATTEMPTS) {
          Thread.sleep(2_000L * attempt);
        }
      }
    }
    throw lastError;
  }

  private static void deleteBucketCollectingErrors(String bucketName, List<Exception> errors) {
    if (bucketName == null) {
      return;
    }
    try {
      adminGcsFs.delete(URI.create("gs://" + bucketName + "/"), /* recursive= */ true);
    } catch (Exception e) {
      errors.add(new IOException("Failed to delete bucket " + bucketName, e));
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

  private String getBucketName() {
    return hnsEnabled ? hnsBucketName : flatBucketName;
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

  private static byte[] gzipBytes(String text) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
      gzipOut.write(text.getBytes(UTF_8));
    }
    return baos.toByteArray();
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
  public void renameContractMatrix_passesHdfsBehaviorOnDisposableBucket() throws Exception {
    String disposableBucket =
        createTestBucket(hnsEnabled ? "ren-hns" : "ren-flat", /* enableHns= */ hnsEnabled);
    URI disposableUri = URI.create("gs://" + disposableBucket + "/");
    try (GoogleHadoopFileSystem disposableGhfs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(
            disposableUri, getDirectoryOpsConfig())) {
      assertThat(disposableGhfs.useAnalyticsCoreDirectoryOps()).isTrue();
      HadoopFileSystemIntegrationHelper helper =
          new HadoopFileSystemIntegrationHelper(disposableGhfs);
      AnalyticsCoreRenameContractBridge.runRenameHelper(
          new HdfsBehavior() {
            @Override
            public MethodOutcome renameFileIntoRootOutcome() {
              return new MethodOutcome(MethodOutcome.Type.RETURNS_TRUE);
            }
          },
          disposableBucket,
          disposableBucket,
          helper);
    } finally {
      adminGcsFs.delete(disposableUri, /* recursive= */ true);
    }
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

    if (hnsEnabled) {
      // Exercise client-side HNS recursive delete path when server-side recursive delete is
      // disabled.
      Configuration clientSideHnsDelete = getDirectoryOpsConfig();
      clientSideHnsDelete.setBoolean(
          "fs.gs.analytics-core.hierarchical.namespace.recursive-delete.enable", false);
      try (GoogleHadoopFileSystem clientDelFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), clientSideHnsDelete)) {
        assertThat(
                clientDelFs
                    .getAnalyticsCoreGcsFs()
                    .getFileSystemOptions()
                    .isHnsRecursiveDeleteEnabled())
            .isFalse();
        Path hnsTree = new Path(testRoot, "client-side-hns-del");
        assertThat(clientDelFs.mkdirs(new Path(hnsTree, "deep/empty"))).isTrue();
        writeText(clientDelFs, new Path(hnsTree, "deep/item.txt"), "client-delete");
        assertThat(clientDelFs.delete(hnsTree, /* recursive= */ true)).isTrue();
        assertThat(clientDelFs.exists(hnsTree)).isFalse();
      }
    }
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

  @Test
  public void protocols_httpGrpcAndBidi_acrossDirOpsReadAndWriteModes() throws Exception {
    for (Protocol protocol : new Protocol[] {Protocol.HTTP, Protocol.GRPC, Protocol.BIDI}) {
      for (int mode = 0; mode < 3; mode++) {
        boolean acRead = mode >= 1;
        boolean acWrite = mode == 2;
        Configuration conf = getDirectoryOpsConfig();
        conf.setBoolean(GCS_ANALYTICS_CORE_ENABLE.getKey(), acRead);
        conf.setBoolean(GCS_ANALYTICS_CORE_WRITE_ENABLE.getKey(), acWrite);
        conf.setBoolean(GCS_GRPC_WRITE_ENABLE.getKey(), false);
        conf.setBoolean("fs.gs." + AnalyticsCoreConfigMapper.BIDI_WRITE_ENABLED_KEY, false);
        if (protocol == Protocol.BIDI && !acRead) {
          // Keep legacy reads off zonal GoogleCloudStorageBidiReadChannel on regional buckets:
          // leave fs.gs.client.type and fs.gs.bidi.enable unset so AnalyticsCoreConfigMapper
          // honors pass-through fs.gs.client.protocol=BIDI while legacy stays on HTTP_API_CLIENT.
          conf.unset(GCS_CLIENT_TYPE.getKey());
          conf.unset(GCS_OPERATION_BIDI_API_ENABLE.getKey());
          conf.set("fs.gs.client.protocol", Protocol.BIDI.name());
        } else {
          GoogleHadoopFSInputStreamAnalyticsIntegrationTest.configureTransport(conf, protocol);
        }

        try (GoogleHadoopFileSystem modeFs =
            GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), conf)) {
          assertThat(
                  modeFs
                      .getAnalyticsCoreGcsFs()
                      .getFileSystemOptions()
                      .getGcsClientOptions()
                      .getProtocol())
              .isEqualTo(protocol);

          Path dir = new Path(testRoot, "proto-" + protocol + "-m" + mode);
          Path src = new Path(dir, "in.txt");
          Path dst = new Path(dir, "out.txt");
          assertThat(modeFs.mkdirs(dir)).isTrue();
          writeText(modeFs, src, "payload-" + protocol + "-" + mode);
          assertThat(modeFs.getFileStatus(src).isFile()).isTrue();
          assertThat(modeFs.listStatus(dir)).hasLength(1);
          assertThat(modeFs.rename(src, dst)).isTrue();
          assertThat(readText(modeFs, dst)).isEqualTo("payload-" + protocol + "-" + mode);
          assertThat(modeFs.delete(dir, /* recursive= */ true)).isTrue();
          assertThat(modeFs.exists(dir)).isFalse();
        }
      }
    }
  }

  @Test
  public void configMatrix_batchMarkerRepairHnsDisableParallelStatusStagingSkipAndCacheFailFast()
      throws Exception {
    // 1. Performance cache + directory ops must fail fast at initialize().
    Configuration cacheConflict = getDirectoryOpsConfig();
    cacheConflict.setBoolean(GCS_PERFORMANCE_CACHE_ENABLE.getKey(), true);
    GoogleHadoopFileSystem failingFs = new GoogleHadoopFileSystem();
    assertThrows(
        IllegalArgumentException.class, () -> failingFs.initialize(getBucketUri(), cacheConflict));

    // 2. Multi-batch HTTP delete (max.requests.per.batch=2) + parallel rename (batch.threads=4)
    //    + marker file pattern (_SUCCESS) + status.parallel.enable=false.
    Configuration batchConf = getDirectoryOpsConfig();
    batchConf.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.HTTP_API_CLIENT);
    batchConf.setInt(GCS_MAX_REQUESTS_PER_BATCH.getKey(), 2);
    batchConf.setInt(GCS_BATCH_THREADS.getKey(), 4);
    batchConf.set(GCS_MARKER_FILE_PATTERN.getKey(), "_SUCCESS");
    batchConf.setBoolean(GCS_STATUS_PARALLEL_ENABLE.getKey(), false);
    try (GoogleHadoopFileSystem batchFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), batchConf)) {
      GcsFileSystemOptions batchFsOpts = batchFs.getAnalyticsCoreGcsFs().getFileSystemOptions();
      assertThat(batchFsOpts.getGcsClientOptions().getMaxRequestsPerBatch()).isEqualTo(2);
      assertThat(batchFsOpts.getGcsClientOptions().getBatchThreads()).isEqualTo(4);
      assertThat(batchFsOpts.getMarkerFilePattern().isPresent()).isTrue();
      assertThat(batchFsOpts.getMarkerFilePattern().get().pattern())
          .isEqualTo("^(?:.+/)?(?:_SUCCESS)$");
      assertThat(batchFsOpts.isMetadataLookupParallelEnabled()).isFalse();

      Path batchSrc = new Path(testRoot, "batch-src");
      Path batchDst = new Path(testRoot, "batch-dst");
      assertThat(batchFs.mkdirs(batchSrc)).isTrue();
      for (int i = 0; i < 6; i++) {
        writeText(batchFs, new Path(batchSrc, "part-0000" + i), "part-" + i);
      }
      writeText(batchFs, new Path(batchSrc, "_SUCCESS"), "");

      assertThat(batchFs.rename(batchSrc, batchDst)).isTrue();
      assertThat(batchFs.exists(batchSrc)).isFalse();
      assertThat(batchFs.listStatus(batchDst)).hasLength(7);
      assertThat(batchFs.exists(new Path(batchDst, "_SUCCESS"))).isTrue();

      assertThat(batchFs.delete(batchDst, /* recursive= */ true)).isTrue();
      assertThat(batchFs.exists(batchDst)).isFalse();
    }

    // 3. Staging-skip applies to legacy create(), while mkdirs still honors conflict check.
    Configuration stagingConf = getDirectoryOpsConfig();
    stagingConf.setBoolean(GCS_CREATE_ITEMS_CONFLICT_CHECK_ENABLE.getKey(), true);
    stagingConf.setBoolean(GCS_CREATE_ITEMS_CONFLICT_CHECK_STAGING_SKIP_ENABLE.getKey(), true);
    try (GoogleHadoopFileSystem stagingFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), stagingConf)) {
      assertThat(
              stagingFs
                  .getAnalyticsCoreGcsFs()
                  .getFileSystemOptions()
                  .isCreateItemsConflictCheckEnabled())
          .isTrue();
      assertThat(stagingFs.getGcsFs().getOptions().isSkipConflictCheckForStagingPathsEnabled())
          .isTrue();

      Path stagingFile = new Path(testRoot, "_temporary/0/part-00000");
      writeText(stagingFs, stagingFile, "staged");
      assertThat(readText(stagingFs, stagingFile)).isEqualTo("staged");

      Path conflictFile = new Path(testRoot, "_temporary/file-blocking-dir");
      writeText(stagingFs, conflictFile, "blocker");
      assertThrows(
          FileAlreadyExistsException.class,
          () -> stagingFs.mkdirs(new Path(conflictFile, "child-dir")));
    }

    // 4. Flat bucket: implicit directory repair enabled vs disabled.
    if (!hnsEnabled) {
      String implicitPrefix = testRoot.toUri().getPath().substring(1) + "/implicit-repair-on";
      StorageResourceId seedOn = new StorageResourceId(getBucketName(), implicitPrefix + "/f.txt");
      try (WritableByteChannel ch =
          adminGcsFs.getGcs().create(seedOn, CreateObjectOptions.DEFAULT_OVERWRITE)) {
        ch.write(ByteBuffer.wrap("seed".getBytes(UTF_8)));
      }
      Configuration repairOn = getDirectoryOpsConfig();
      repairOn.setBoolean(GCS_REPAIR_IMPLICIT_DIRECTORIES_ENABLE.getKey(), true);
      try (GoogleHadoopFileSystem repairOnFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), repairOn)) {
        Path parent = new Path(testRoot, "implicit-repair-on");
        assertThat(repairOnFs.delete(new Path(parent, "f.txt"), false)).isTrue();
        assertThat(repairOnFs.getFileStatus(parent).isDirectory()).isTrue();
      }

      String implicitOffPrefix = testRoot.toUri().getPath().substring(1) + "/implicit-repair-off";
      StorageResourceId seedOff =
          new StorageResourceId(getBucketName(), implicitOffPrefix + "/f.txt");
      try (WritableByteChannel ch =
          adminGcsFs.getGcs().create(seedOff, CreateObjectOptions.DEFAULT_OVERWRITE)) {
        ch.write(ByteBuffer.wrap("seed".getBytes(UTF_8)));
      }
      Configuration repairOff = getDirectoryOpsConfig();
      repairOff.setBoolean(GCS_REPAIR_IMPLICIT_DIRECTORIES_ENABLE.getKey(), false);
      try (GoogleHadoopFileSystem repairOffFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), repairOff)) {
        Path parent = new Path(testRoot, "implicit-repair-off");
        assertThat(repairOffFs.delete(new Path(parent, "f.txt"), false)).isTrue();
        assertThrows(FileNotFoundException.class, () -> repairOffFs.getFileStatus(parent));
      }
    }

    // 5. HNS bucket with fs.gs.hierarchical.namespace.folders.enable=false runs in flat mode.
    if (hnsEnabled) {
      Configuration hnsOff = getDirectoryOpsConfig();
      hnsOff.setBoolean(GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(), false);
      try (GoogleHadoopFileSystem hnsOffFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), hnsOff)) {
        assertThat(hnsOffFs.getAnalyticsCoreGcsFs().getFileSystemOptions().isHnsApiEnabled())
            .isFalse();
        Path dir = new Path(testRoot, "hns-disabled-flat");
        Path file = new Path(dir, "f.txt");
        writeText(hnsOffFs, file, "flat-on-hns");
        assertThat(hnsOffFs.getFileStatus(file).isFile()).isTrue();
        assertThat(hnsOffFs.delete(dir, /* recursive= */ true)).isTrue();
      }
    }
  }

  @Test
  public void googleHadoopFs_abstractFileSystemWrapper_routesDirectoryOpsThroughAnalyticsCore()
      throws Exception {
    GoogleHadoopFileSystem wrappedGhfs = new GoogleHadoopFileSystem();
    try {
      GoogleHadoopFS abstractFs =
          new GoogleHadoopFS(wrappedGhfs, getBucketUri(), getDirectoryOpsConfig());
      assertThat(wrappedGhfs.useAnalyticsCoreDirectoryOps()).isTrue();

      Path dir = new Path(testRoot, "afs-dir");
      Path renamedDir = new Path(testRoot, "afs-dir-renamed");
      Path child = new Path(dir, "item.txt");

      abstractFs.mkdir(dir, FsPermission.getDirDefault(), /* createParent= */ true);
      writeText(wrappedGhfs, child, "afs-content");

      assertThat(abstractFs.getFileStatus(dir).isDirectory()).isTrue();
      assertThat(abstractFs.listStatus(dir)).hasLength(1);
      abstractFs.renameInternal(dir, renamedDir);
      assertThat(abstractFs.getFileStatus(new Path(renamedDir, "item.txt")).isFile()).isTrue();
      assertThat(abstractFs.delete(renamedDir, /* recursive= */ true)).isTrue();
      assertThrows(FileNotFoundException.class, () -> abstractFs.getFileStatus(renamedDir));
    } finally {
      wrappedGhfs.close();
    }
  }

  @Test
  public void gzipContentEncoding_legacyOpenWithFileStatus_respectsGzipGuardOnHttpAndGrpc()
      throws Exception {
    String objectName = testRoot.toUri().getPath().substring(1) + "/compressed.txt.gz";
    String plainPayload = "gzip-fidelity-check-payload";
    StorageResourceId gzipId = new StorageResourceId(getBucketName(), objectName);
    CreateObjectOptions gzipCreateOpts =
        CreateObjectOptions.builder()
            .setContentEncoding("gzip")
            .setContentType("application/octet-stream")
            .setOverwriteExisting(true)
            .build();
    try (WritableByteChannel ch = adminGcsFs.getGcs().create(gzipId, gzipCreateOpts)) {
      ch.write(ByteBuffer.wrap(gzipBytes(plainPayload)));
    }
    Path gzipPath = new Path(testRoot, "compressed.txt.gz");

    for (ClientType clientType :
        new ClientType[] {ClientType.HTTP_API_CLIENT, ClientType.STORAGE_CLIENT}) {
      Configuration blockedConf = getDirectoryOpsConfig();
      blockedConf.setBoolean(GCS_ANALYTICS_CORE_ENABLE.getKey(), false);
      blockedConf.setEnum(GCS_CLIENT_TYPE.getKey(), clientType);
      blockedConf.setBoolean(GCS_INPUT_STREAM_SUPPORT_GZIP_ENCODING_ENABLE.getKey(), false);
      try (GoogleHadoopFileSystem blockedFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), blockedConf)) {
        FileStatus status = blockedFs.getFileStatus(gzipPath);
        IOException thrown = assertThrows(IOException.class, () -> blockedFs.open(status));
        assertThat(thrown.getMessage().toLowerCase()).contains("gzip");
      }

      Configuration allowedConf = getDirectoryOpsConfig();
      allowedConf.setBoolean(GCS_ANALYTICS_CORE_ENABLE.getKey(), false);
      allowedConf.setEnum(GCS_CLIENT_TYPE.getKey(), clientType);
      allowedConf.setBoolean(GCS_INPUT_STREAM_SUPPORT_GZIP_ENCODING_ENABLE.getKey(), true);
      try (GoogleHadoopFileSystem allowedFs =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), allowedConf)) {
        FileStatus status = allowedFs.getFileStatus(gzipPath);
        try (FSDataInputStream in = allowedFs.open(status)) {
          ByteArrayOutputStream baos = new ByteArrayOutputStream();
          byte[] buf = new byte[1024];
          int n;
          while ((n = in.read(buf)) >= 0) {
            baos.write(buf, 0, n);
          }
          assertThat(baos.toString(UTF_8)).isEqualTo(plainPayload);
        }
      }
    }
  }

  @Test
  public void specialCharacters_and_hnsLegacyInteroperability() throws Exception {
    Path specialDir = new Path(testRoot, "dir with space");
    assertThat(ghfs.mkdirs(specialDir)).isTrue();
    String[] fileNames = {
      "file with space.txt", "pct%20literal.txt", "hash#1.txt", "q?mark.txt", "unicode-日本語.txt"
    };
    for (String name : fileNames) {
      Path file = new Path(specialDir, name);
      writeText(ghfs, file, "content:" + name);
      assertThat(ghfs.getFileStatus(file).isFile()).isTrue();
      assertThat(readText(ghfs, file)).isEqualTo("content:" + name);
    }
    assertThat(ghfs.listStatus(specialDir)).hasLength(fileNames.length);

    Path renamedSpecialDir = new Path(testRoot, "renamed dir with space");
    assertThat(ghfs.rename(specialDir, renamedSpecialDir)).isTrue();
    assertThat(ghfs.listStatus(renamedSpecialDir)).hasLength(fileNames.length);
    assertThat(ghfs.delete(renamedSpecialDir, /* recursive= */ true)).isTrue();
    assertThat(ghfs.exists(renamedSpecialDir)).isFalse();

    if (hnsEnabled) {
      Path emptyNativeFolder = new Path(testRoot, "ac-created-empty-hns-folder");
      assertThat(ghfs.mkdirs(emptyNativeFolder)).isTrue();

      Configuration legacyOptOn = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
      legacyOptOn.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), false);
      legacyOptOn.setBoolean(GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(), true);
      legacyOptOn.setBoolean(GCS_HNS_OPTIMIZATION_ENABLE.getKey(), true);
      try (GoogleHadoopFileSystem legacyFsOn =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), legacyOptOn)) {
        assertThat(legacyFsOn.getFileStatus(emptyNativeFolder).isDirectory()).isTrue();
      }

      Configuration legacyOptOff = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
      legacyOptOff.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), false);
      legacyOptOff.setBoolean(GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(), true);
      legacyOptOff.setBoolean(GCS_HNS_OPTIMIZATION_ENABLE.getKey(), false);
      try (GoogleHadoopFileSystem legacyFsOff =
          GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), legacyOptOff)) {
        assertThrows(
            FileNotFoundException.class, () -> legacyFsOff.getFileStatus(emptyNativeFolder));
      }
    }
  }

  @Test
  public void routingProof_mockLegacyZeroInteractions_and_protocolCounterDeltas() throws Exception {
    // Seed live data through the setup GHFS so the mock-legacy GHFS only performs directory ops.
    Path seedDir = new Path(testRoot, "routing-proof");
    Path seedFile = new Path(seedDir, "seed.txt");
    writeText(ghfs, seedFile, "routing-proof-payload");

    // 1. Airtight positive Analytics Core proof (works for both flat and HNS, incl. RenameFolder):
    //    mock legacy gcsio + real GcsFileSystemImpl talking to the live bucket.
    Configuration acConf = getDirectoryOpsConfig();
    acConf.setEnum(GCS_FILE_CHECKSUM_TYPE.getKey(), GcsFileChecksumType.CRC32C);
    Map<String, String> mapped =
        AnalyticsCoreConfigMapper.mapConfigs(acConf, GCS_CONFIG_PREFIX + ".");
    GcsFileSystemOptions acOptions =
        GcsFileSystemOptions.createFromOptions(mapped, GCS_CONFIG_PREFIX + ".");
    GcsFileSystem realAcFs =
        new GcsFileSystemImpl(GoogleCloudStorageTestHelper.getCredentials(), acOptions);
    GoogleCloudStorageFileSystem mockLegacyGcsFs = mock(GoogleCloudStorageFileSystem.class);

    GoogleHadoopFileSystem routedGhfs = new GoogleHadoopFileSystem(mockLegacyGcsFs, realAcFs);
    try {
      routedGhfs.initialize(getBucketUri(), acConf);
      assertThat(routedGhfs.useAnalyticsCoreDirectoryOps()).isTrue();

      Path createdDir = new Path(seedDir, "ac-dir/empty-leaf");
      assertThat(routedGhfs.mkdirs(createdDir)).isTrue();
      assertThat(routedGhfs.getFileStatus(createdDir).isDirectory()).isTrue();
      Configuration fileHint = new Configuration(/* loadDefaults= */ false);
      fileHint.set(GoogleHadoopFileSystem.GETFILESTATUS_FILETYPE_HINT, "file");
      assertThat(routedGhfs.getFileStatusWithHint(seedFile, fileHint).isFile()).isTrue();
      assertThat(routedGhfs.listStatus(seedDir)).hasLength(2);
      assertThat(routedGhfs.globStatus(new Path(seedDir, "*.txt"))).hasLength(1);
      FileChecksum checksum = routedGhfs.getFileChecksum(seedFile);
      assertThat(checksum).isNotNull();
      assertThat(checksum.getAlgorithmName()).isEqualTo("COMPOSITE-CRC32C");

      Path renamedDir = new Path(seedDir, "ac-dir-renamed");
      assertThat(routedGhfs.rename(new Path(seedDir, "ac-dir"), renamedDir)).isTrue();
      assertThat(routedGhfs.getFileStatus(new Path(renamedDir, "empty-leaf")).isDirectory())
          .isTrue();
      assertThat(routedGhfs.delete(renamedDir, /* recursive= */ true)).isTrue();

      // Verify BEFORE close() because close() calls mockLegacyGcsFs.close().
      verifyNoInteractions(mockLegacyGcsFs);
    } finally {
      routedGhfs.close();
    }

    // 2. Protocol-specific counter delta checks on full GHFS instances with legacy controls.
    StorageStatistics stats = TestUtils.getStorageStatistics();

    // 2a. HTTP_API_CLIENT: Analytics Core dir ops produce 0 delta on JSON + API counters,
    //     while legacy HTTP positive control increments GCS_METADATA_REQUEST &
    // GCS_API_REQUEST_COUNT.
    Configuration httpAcConf = getDirectoryOpsConfig();
    httpAcConf.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.HTTP_API_CLIENT);
    httpAcConf.setEnum(GCS_FILE_CHECKSUM_TYPE.getKey(), GcsFileChecksumType.CRC32C);
    try (GoogleHadoopFileSystem httpAcFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), httpAcConf)) {
      long metaBefore = stats.getLong(GCS_METADATA_REQUEST.getSymbol());
      long listDirBefore = stats.getLong(GCS_LIST_DIR_REQUEST.getSymbol());
      long listFileBefore = stats.getLong(GCS_LIST_FILE_REQUEST.getSymbol());
      long apiBefore = stats.getLong(GCS_API_REQUEST_COUNT.getSymbol());

      Path httpDir = new Path(seedDir, "http-ac-check");
      assertThat(httpAcFs.mkdirs(httpDir)).isTrue();
      assertThat(httpAcFs.getFileStatus(seedFile).isFile()).isTrue();
      assertThat(httpAcFs.listStatus(seedDir)).isNotEmpty();
      assertThat(httpAcFs.getFileChecksum(seedFile)).isNotNull();
      Path httpRenamed = new Path(seedDir, "http-ac-check-moved");
      assertThat(httpAcFs.rename(httpDir, httpRenamed)).isTrue();
      assertThat(httpAcFs.delete(httpRenamed, /* recursive= */ true)).isTrue();

      assertThat(stats.getLong(GCS_METADATA_REQUEST.getSymbol()) - metaBefore).isEqualTo(0L);
      assertThat(stats.getLong(GCS_LIST_DIR_REQUEST.getSymbol()) - listDirBefore).isEqualTo(0L);
      assertThat(stats.getLong(GCS_LIST_FILE_REQUEST.getSymbol()) - listFileBefore).isEqualTo(0L);
      assertThat(stats.getLong(GCS_API_REQUEST_COUNT.getSymbol()) - apiBefore).isEqualTo(0L);
    }

    Configuration httpLegacyConf = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
    httpLegacyConf.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), false);
    httpLegacyConf.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.HTTP_API_CLIENT);
    try (GoogleHadoopFileSystem httpLegacyFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), httpLegacyConf)) {
      long metaBefore = stats.getLong(GCS_METADATA_REQUEST.getSymbol());
      long apiBefore = stats.getLong(GCS_API_REQUEST_COUNT.getSymbol());
      assertThat(httpLegacyFs.getFileStatus(seedFile).isFile()).isTrue();
      assertThat(stats.getLong(GCS_METADATA_REQUEST.getSymbol()) - metaBefore).isGreaterThan(0L);
      assertThat(stats.getLong(GCS_API_REQUEST_COUNT.getSymbol()) - apiBefore).isGreaterThan(0L);
    }

    // 2b. STORAGE_CLIENT (gRPC): Analytics Core dir ops produce 0 delta on GCS_API_REQUEST_COUNT,
    //     while legacy gRPC positive control object lookup increments GCS_API_REQUEST_COUNT.
    Configuration grpcAcConf = getDirectoryOpsConfig();
    grpcAcConf.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    try (GoogleHadoopFileSystem grpcAcFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), grpcAcConf)) {
      long apiBefore = stats.getLong(GCS_API_REQUEST_COUNT.getSymbol());
      Path grpcDir = new Path(seedDir, "grpc-ac-check");
      assertThat(grpcAcFs.mkdirs(grpcDir)).isTrue();
      assertThat(grpcAcFs.getFileStatus(seedFile).isFile()).isTrue();
      assertThat(grpcAcFs.listStatus(seedDir)).isNotEmpty();
      Path grpcRenamed = new Path(seedDir, "grpc-ac-check-moved");
      assertThat(grpcAcFs.rename(grpcDir, grpcRenamed)).isTrue();
      assertThat(grpcAcFs.delete(grpcRenamed, /* recursive= */ true)).isTrue();
      assertThat(stats.getLong(GCS_API_REQUEST_COUNT.getSymbol()) - apiBefore).isEqualTo(0L);
    }

    Configuration grpcLegacyConf = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
    grpcLegacyConf.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), false);
    grpcLegacyConf.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    try (GoogleHadoopFileSystem grpcLegacyFs =
        GoogleHadoopFileSystemIntegrationHelper.createGhfs(getBucketUri(), grpcLegacyConf)) {
      long apiBefore = stats.getLong(GCS_API_REQUEST_COUNT.getSymbol());
      assertThat(grpcLegacyFs.getFileStatus(seedFile).isFile()).isTrue();
      assertThat(stats.getLong(GCS_API_REQUEST_COUNT.getSymbol()) - apiBefore).isGreaterThan(0L);
    }
  }
}
