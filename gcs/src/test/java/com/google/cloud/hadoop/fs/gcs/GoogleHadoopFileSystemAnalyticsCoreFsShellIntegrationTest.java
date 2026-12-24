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
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_FILE_CHECKSUM_TYPE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_HIERARCHICAL_NAMESPACE_ENABLE;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GcsFileChecksumType;
import com.google.cloud.hadoop.gcsio.CreateBucketOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemIntegrationHelper;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.TestBucketHelper;
import com.google.cloud.hadoop.gcsio.testing.TestConfiguration;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FsShell;
import org.apache.hadoop.util.ToolRunner;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * Live HDFS CLI ({@link FsShell}) integration tests validating {@code
 * fs.gs.analytics.core.directory.operations.enable=true} across both flat and Hierarchical
 * Namespace (HNS) regional GCS buckets.
 *
 * <p>Keeps Hadoop {@link FileSystem} caching enabled and closes cached filesystems via {@link
 * FileSystem#closeAll()} between test cases to prevent leaking uncached {@link
 * GoogleHadoopFileSystem} instances.
 */
@RunWith(Parameterized.class)
public class GoogleHadoopFileSystemAnalyticsCoreFsShellIntegrationTest {

  private static final String TEST_REGION = "us-central1";
  private static final int BUCKET_CREATE_MAX_ATTEMPTS = 5;
  private static final TestBucketHelper BUCKET_HELPER =
      new TestBucketHelper("dataproc-gcs-ac-shell");

  private static GoogleCloudStorageFileSystem adminGcsFs;
  private static String flatBucketName;
  private static String hnsBucketName;

  @Parameter public boolean hnsEnabled;

  @Parameters(name = "hnsEnabled={0}")
  public static Iterable<Object[]> parameters() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  @Rule public TemporaryFolder localTmp = new TemporaryFolder();

  private Configuration shellConf;
  private String rootUri;

  @BeforeClass
  public static void beforeClass() throws Exception {
    String projectId = TestConfiguration.getInstance().getProjectId();
    adminGcsFs = GoogleCloudStorageFileSystemIntegrationHelper.createGcsFs(projectId);
    flatBucketName = createTestBucket("flat", /* enableHns= */ false);
    hnsBucketName = createTestBucket("hns", /* enableHns= */ true);
  }

  @AfterClass
  public static void afterClass() throws Exception {
    List<Exception> cleanupErrors = new ArrayList<>();
    try {
      FileSystem.closeAll();
    } catch (IOException e) {
      cleanupErrors.add(new IOException("Failed to close cached Hadoop FileSystem instances", e));
    }
    if (adminGcsFs != null) {
      try {
        deleteBucketCollectingErrors(flatBucketName, cleanupErrors);
        deleteBucketCollectingErrors(hnsBucketName, cleanupErrors);
      } finally {
        try {
          adminGcsFs.close();
        } catch (RuntimeException e) {
          cleanupErrors.add(new IOException("Failed to close adminGcsFs", e));
        }
      }
    }
    if (!cleanupErrors.isEmpty()) {
      IOException failure = new IOException("Failed to clean up one or more FsShell test buckets");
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
    FileSystem.closeAll();
    shellConf = GoogleHadoopFileSystemIntegrationHelper.getTestConfig();
    shellConf.setBoolean(GCS_ANALYTICS_CORE_DIRECTORY_OPERATIONS_ENABLE.getKey(), true);
    shellConf.setBoolean(GCS_HIERARCHICAL_NAMESPACE_ENABLE.getKey(), true);
    shellConf.setEnum(GCS_FILE_CHECKSUM_TYPE.getKey(), GcsFileChecksumType.CRC32C);

    String bucket = hnsEnabled ? hnsBucketName : flatBucketName;
    URI bucketUri = URI.create("gs://" + bucket + "/");
    rootUri = bucketUri + "shell-" + UUID.randomUUID();

    // Verify the cached FileSystem reused by FsShell enables Analytics Core directory operations
    // and matches the expected flat vs. HNS bucket mode.
    FileSystem cachedFs = FileSystem.get(bucketUri, shellConf);
    assertThat(cachedFs).isInstanceOf(GoogleHadoopFileSystem.class);
    GoogleHadoopFileSystem cachedGhfs = (GoogleHadoopFileSystem) cachedFs;
    assertThat(cachedGhfs.useAnalyticsCoreDirectoryOps()).isTrue();
    assertThat(cachedGhfs.getGcsFs().getGcs().isHnBucket(bucketUri)).isEqualTo(hnsEnabled);
  }

  @After
  public void tearDown() throws Exception {
    try {
      if (rootUri != null && shellConf != null) {
        runShell(shellConf, "-rm", "-r", "-f", rootUri);
      }
    } finally {
      FileSystem.closeAll();
    }
  }

  private static final class ShellResult {
    final int exitCode;
    final String stdout;
    final String stderr;

    ShellResult(int exitCode, String stdout, String stderr) {
      this.exitCode = exitCode;
      this.stdout = stdout;
      this.stderr = stderr;
    }
  }

  private static ShellResult runShell(Configuration conf, String... args) throws Exception {
    PrintStream origOut = System.out;
    PrintStream origErr = System.err;
    ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
    ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
    FsShell shell = new FsShell(conf);
    int exitCode;
    try (PrintStream capOut = new PrintStream(outBuf, true, UTF_8.name());
        PrintStream capErr = new PrintStream(errBuf, true, UTF_8.name())) {
      System.setOut(capOut);
      System.setErr(capErr);
      exitCode = ToolRunner.run(conf, shell, args);
    } finally {
      System.setOut(origOut);
      System.setErr(origErr);
      shell.close();
    }
    return new ShellResult(exitCode, outBuf.toString(UTF_8), errBuf.toString(UTF_8));
  }

  private static ShellResult assertShellOk(Configuration conf, String... args) throws Exception {
    ShellResult res = runShell(conf, args);
    assertWithMessage(
            "FsShell %s failed with exit=%s, stdout=%s, stderr=%s",
            Arrays.toString(args), res.exitCode, res.stdout, res.stderr)
        .that(res.exitCode)
        .isEqualTo(0);
    return res;
  }

  @Test
  public void mkdirLsStatAndTestCommands() throws Exception {
    String nestedDir = rootUri + "/a/b/empty";
    assertShellOk(shellConf, "-mkdir", "-p", nestedDir);

    // -test predicates on directory and missing paths.
    assertShellOk(shellConf, "-test", "-e", nestedDir);
    assertShellOk(shellConf, "-test", "-d", nestedDir);
    assertThat(runShell(shellConf, "-test", "-f", nestedDir).exitCode).isNotEqualTo(0);
    assertThat(runShell(shellConf, "-test", "-e", rootUri + "/missing").exitCode).isNotEqualTo(0);

    // -touchz creates a 0-byte file; test -f, -z, -s predicates.
    String zeroFile = rootUri + "/a/b/zero.txt";
    assertShellOk(shellConf, "-touchz", zeroFile);
    assertShellOk(shellConf, "-test", "-f", zeroFile);
    assertShellOk(shellConf, "-test", "-z", zeroFile);
    assertThat(runShell(shellConf, "-test", "-s", zeroFile).exitCode).isNotEqualTo(0);

    // -ls, -ls -d, -ls -R, and -stat.
    ShellResult ls = assertShellOk(shellConf, "-ls", rootUri + "/a/b");
    assertThat(ls.stdout).contains("empty");
    assertThat(ls.stdout).contains("zero.txt");

    ShellResult lsD = assertShellOk(shellConf, "-ls", "-d", nestedDir);
    assertThat(lsD.stdout).contains(nestedDir);

    ShellResult lsR = assertShellOk(shellConf, "-ls", "-R", rootUri);
    assertThat(lsR.stdout).contains(nestedDir);
    assertThat(lsR.stdout).contains(zeroFile);

    ShellResult statDir = assertShellOk(shellConf, "-stat", "%n %F", nestedDir);
    assertThat(statDir.stdout.trim()).isEqualTo("empty directory");
    ShellResult statFile = assertShellOk(shellConf, "-stat", "%n %b %F", zeroFile);
    assertThat(statFile.stdout.trim()).isEqualTo("zero.txt 0 regular file");
  }

  @Test
  public void putGetCatHeadTailCpGetmergeAndAppendToFileCommands() throws Exception {
    File localA = localTmp.newFile("alpha.txt");
    File localB = localTmp.newFile("beta.txt");
    File localExtra = localTmp.newFile("extra.txt");
    Files.writeString(localA.toPath(), "line1\nline2\n", UTF_8);
    Files.writeString(localB.toPath(), "line3\nline4\n", UTF_8);
    Files.writeString(localExtra.toPath(), "appended-line\n", UTF_8);

    String dir = rootUri + "/io";
    assertShellOk(shellConf, "-mkdir", "-p", dir);

    String remoteA = dir + "/alpha.txt";
    String remoteB = dir + "/beta.txt";
    assertShellOk(shellConf, "-put", localA.getAbsolutePath(), remoteA);
    assertShellOk(shellConf, "-copyFromLocal", localB.getAbsolutePath(), remoteB);

    // -test -s (non-empty)
    assertShellOk(shellConf, "-test", "-s", remoteA);

    // -cat, -head, -tail
    assertThat(assertShellOk(shellConf, "-cat", remoteA).stdout).isEqualTo("line1\nline2\n");
    assertThat(assertShellOk(shellConf, "-head", remoteA).stdout).contains("line1");
    assertThat(assertShellOk(shellConf, "-tail", remoteA).stdout).contains("line2");

    // -cp
    String copied = dir + "/alpha-copy.txt";
    assertShellOk(shellConf, "-cp", remoteA, copied);
    assertThat(assertShellOk(shellConf, "-cat", copied).stdout).isEqualTo("line1\nline2\n");

    // -get and -copyToLocal
    File outGet = new File(localTmp.getRoot(), "out-get.txt");
    File outCopy = new File(localTmp.getRoot(), "out-copy.txt");
    assertShellOk(shellConf, "-get", remoteA, outGet.getAbsolutePath());
    assertShellOk(shellConf, "-copyToLocal", remoteB, outCopy.getAbsolutePath());
    assertThat(Files.readString(outGet.toPath(), UTF_8)).isEqualTo("line1\nline2\n");
    assertThat(Files.readString(outCopy.toPath(), UTF_8)).isEqualTo("line3\nline4\n");

    // -getmerge
    File merged = new File(localTmp.getRoot(), "merged.txt");
    assertShellOk(shellConf, "-getmerge", dir, merged.getAbsolutePath());
    String mergedContent = Files.readString(merged.toPath(), UTF_8);
    assertThat(mergedContent).contains("line1\nline2\n");
    assertThat(mergedContent).contains("line3\nline4\n");

    // -checksum (CRC32C configured explicitly; never NONE)
    ShellResult checksumRes = assertShellOk(shellConf, "-checksum", remoteA);
    assertThat(checksumRes.stdout).contains("COMPOSITE-CRC32C");
    assertThat(checksumRes.stdout).doesNotContain("NONE");

    // -appendToFile (uses composeObjects; verify contents and CRC32C, not MD5)
    assertShellOk(shellConf, "-appendToFile", localExtra.getAbsolutePath(), remoteA);
    assertThat(assertShellOk(shellConf, "-cat", remoteA).stdout)
        .isEqualTo("line1\nline2\nappended-line\n");
    ShellResult postAppendCrc = assertShellOk(shellConf, "-checksum", remoteA);
    assertThat(postAppendCrc.stdout).contains("COMPOSITE-CRC32C");
  }

  @Test
  public void mvRmRmdirDuCountFindAndGlobCommands() throws Exception {
    File f1 = localTmp.newFile("one.txt");
    File f2 = localTmp.newFile("two.txt");
    File f3 = localTmp.newFile("three.csv");
    Files.writeString(f1.toPath(), "11111", UTF_8);
    Files.writeString(f2.toPath(), "2222222222", UTF_8);
    Files.writeString(f3.toPath(), "333", UTF_8);

    String srcDir = rootUri + "/src-dir";
    String emptySub = srcDir + "/empty-sub";
    assertShellOk(shellConf, "-mkdir", "-p", emptySub);
    assertShellOk(shellConf, "-put", f1.getAbsolutePath(), srcDir + "/one.txt");
    assertShellOk(shellConf, "-put", f2.getAbsolutePath(), srcDir + "/two.txt");
    assertShellOk(shellConf, "-put", f3.getAbsolutePath(), srcDir + "/three.csv");

    // -du, -du -s, -count, -find, and wildcard glob -ls
    ShellResult du = assertShellOk(shellConf, "-du", "-s", srcDir);
    assertThat(du.stdout.trim()).matches("18\\s+18\\s+.*");
    ShellResult count = assertShellOk(shellConf, "-count", srcDir);
    assertThat(count.stdout.trim()).matches("2\\s+3\\s+18\\s+.*");
    ShellResult find = assertShellOk(shellConf, "-find", srcDir, "-name", "*.txt");
    assertThat(find.stdout).contains("one.txt");
    assertThat(find.stdout).contains("two.txt");
    assertThat(find.stdout).doesNotContain("three.csv");
    ShellResult globLs = assertShellOk(shellConf, "-ls", srcDir + "/*.txt");
    assertThat(globLs.stdout).contains("one.txt");
    assertThat(globLs.stdout).contains("two.txt");
    assertThat(globLs.stdout).doesNotContain("three.csv");

    // -mv wildcard multi-file into target dir
    String txtBucketDir = rootUri + "/txt-only";
    assertShellOk(shellConf, "-mkdir", "-p", txtBucketDir);
    assertShellOk(shellConf, "-mv", srcDir + "/*.txt", txtBucketDir);
    assertShellOk(shellConf, "-test", "-f", txtBucketDir + "/one.txt");
    assertShellOk(shellConf, "-test", "-f", txtBucketDir + "/two.txt");

    // -mv directory to missing destination (exact target; atomic RenameFolder on HNS)
    String movedExact = rootUri + "/moved-exact";
    assertShellOk(shellConf, "-mv", srcDir, movedExact);
    assertShellOk(shellConf, "-test", "-d", movedExact + "/empty-sub");
    assertShellOk(shellConf, "-test", "-f", movedExact + "/three.csv");
    assertThat(runShell(shellConf, "-test", "-e", srcDir).exitCode).isNotEqualTo(0);

    // -mv directory into existing directory (Hadoop move-into-dir semantics)
    String existingParent = rootUri + "/parent-dst";
    assertShellOk(shellConf, "-mkdir", "-p", existingParent);
    assertShellOk(shellConf, "-mv", movedExact, existingParent);
    assertShellOk(shellConf, "-test", "-d", existingParent + "/moved-exact/empty-sub");
    assertShellOk(shellConf, "-test", "-f", existingParent + "/moved-exact/three.csv");

    // -rmdir fails on non-empty dir and succeeds on empty dir / empty HNS folder
    ShellResult rmdirNonEmpty = runShell(shellConf, "-rmdir", existingParent + "/moved-exact");
    assertThat(rmdirNonEmpty.exitCode).isNotEqualTo(0);
    assertThat(rmdirNonEmpty.stderr.toLowerCase()).contains("not empty");
    assertShellOk(shellConf, "-rmdir", existingParent + "/moved-exact/empty-sub");
    assertThat(
            runShell(shellConf, "-test", "-e", existingParent + "/moved-exact/empty-sub").exitCode)
        .isNotEqualTo(0);

    // -rm single file, -rm missing fails, -rm -f missing succeeds, -rm -r cleans tree
    assertShellOk(shellConf, "-rm", existingParent + "/moved-exact/three.csv");
    ShellResult rmMissing = runShell(shellConf, "-rm", existingParent + "/moved-exact/three.csv");
    assertThat(rmMissing.exitCode).isNotEqualTo(0);
    assertThat(rmMissing.stderr).contains("No such file or directory");
    assertShellOk(shellConf, "-rm", "-f", existingParent + "/moved-exact/three.csv");
    assertShellOk(shellConf, "-rm", "-r", existingParent);
    assertThat(runShell(shellConf, "-test", "-e", existingParent).exitCode).isNotEqualTo(0);
  }

  @Test
  public void putDirectorySemantics_negativeExitCodes_and_spacesInPaths() throws Exception {
    // 1. -put -f localFile existingEmptyDir exits 0 and creates existingEmptyDir/<localFileName>.
    File sample = localTmp.newFile("sample.txt");
    Files.writeString(sample.toPath(), "sample-data", UTF_8);
    String emptyDir = rootUri + "/empty-target";
    assertShellOk(shellConf, "-mkdir", "-p", emptyDir);
    assertShellOk(shellConf, "-put", "-f", sample.getAbsolutePath(), emptyDir);
    assertThat(assertShellOk(shellConf, "-cat", emptyDir + "/sample.txt").stdout)
        .isEqualTo("sample-data");

    // 2. Precreated child directory colliding with resolved target causes -put -f -d to fail.
    String collisionParent = rootUri + "/collision-parent";
    String collisionChildDir = collisionParent + "/sample.txt";
    assertShellOk(shellConf, "-mkdir", "-p", collisionChildDir);
    ShellResult putDirCollision =
        runShell(shellConf, "-put", "-f", "-d", sample.getAbsolutePath(), collisionParent);
    assertThat(putDirCollision.exitCode).isNotEqualTo(0);
    assertThat(putDirCollision.stderr).containsMatch("(?im)^put:.*file exists");
    assertShellOk(shellConf, "-test", "-d", collisionChildDir);

    // 3. -ls / -stat missing, -mv dir into self / subdir all exit non-zero with error stderr.
    ShellResult lsMissing = runShell(shellConf, "-ls", rootUri + "/missing-item");
    assertThat(lsMissing.exitCode).isNotEqualTo(0);
    assertThat(lsMissing.stderr).contains("No such file or directory");

    ShellResult statMissing = runShell(shellConf, "-stat", "%n", rootUri + "/missing-item");
    assertThat(statMissing.exitCode).isNotEqualTo(0);
    assertThat(statMissing.stderr).contains("No such file or directory");

    ShellResult mvSelf = runShell(shellConf, "-mv", collisionParent, collisionParent);
    assertThat(mvSelf.exitCode).isNotEqualTo(0);
    assertThat(mvSelf.stderr).isNotEmpty();

    ShellResult mvSubdir =
        runShell(shellConf, "-mv", collisionParent, collisionParent + "/nested-dst");
    assertThat(mvSubdir.exitCode).isNotEqualTo(0);
    assertThat(mvSubdir.stderr).isNotEmpty();

    // 4. Paths containing spaces work end-to-end across FsShell commands.
    String spaceDir = rootUri + "/dir with spaces";
    String spaceFile = spaceDir + "/file with spaces.txt";
    String renamedSpaceDir = rootUri + "/renamed dir with spaces";
    assertShellOk(shellConf, "-mkdir", "-p", spaceDir);
    assertShellOk(shellConf, "-put", sample.getAbsolutePath(), spaceFile);
    assertThat(assertShellOk(shellConf, "-ls", spaceDir).stdout).contains("file with spaces.txt");
    assertThat(assertShellOk(shellConf, "-cat", spaceFile).stdout).isEqualTo("sample-data");
    assertShellOk(shellConf, "-mv", spaceDir, renamedSpaceDir);
    assertShellOk(shellConf, "-test", "-f", renamedSpaceDir + "/file with spaces.txt");
    assertShellOk(shellConf, "-rm", "-r", renamedSpaceDir);
    assertThat(runShell(shellConf, "-test", "-e", renamedSpaceDir).exitCode).isNotEqualTo(0);
  }
}
