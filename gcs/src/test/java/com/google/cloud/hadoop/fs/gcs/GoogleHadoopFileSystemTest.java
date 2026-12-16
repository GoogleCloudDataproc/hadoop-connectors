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

package com.google.cloud.hadoop.fs.gcs;

import static com.google.cloud.hadoop.fs.gcs.GhfsStatistic.STREAM_READ_OPERATIONS;
import static com.google.cloud.hadoop.fs.gcs.GhfsStatistic.STREAM_WRITE_OPERATIONS;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.BLOCK_SIZE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemConfiguration.GCS_CLIENT_TYPE;
import static com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystemTestHelper.createInMemoryGoogleHadoopFileSystem;
import static com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage.getInMemoryGoogleCloudStorageOptions;
import static com.google.cloud.hadoop.util.interceptors.InvocationIdInterceptor.GCCL_INVOCATION_ID_PREFIX;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions.Protocol;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemImpl;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.GcsRetryOptions;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.hadoop.fs.gcs.auth.AbstractDelegationTokenBinding;
import com.google.cloud.hadoop.fs.gcs.auth.TestDelegationTokenBindingImpl;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.MethodOutcome;
import com.google.cloud.hadoop.gcsio.StorageResourceId;
import com.google.cloud.hadoop.gcsio.UriPaths;
import com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage;
import com.google.cloud.hadoop.util.AccessTokenProvider;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import com.google.cloud.hadoop.util.InvocationIdContext;
import com.google.cloud.hadoop.util.LoggingFormatter;
import com.google.cloud.hadoop.util.interceptors.LoggingInterceptor;
import com.google.cloud.hadoop.util.testing.TestingAccessTokenProvider;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.IntFunction;
import java.util.logging.Formatter;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.StreamHandler;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FutureDataInputStreamBuilder;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.ArgumentCaptor;

/** Unit tests for {@link GoogleHadoopFileSystem} class. */
@RunWith(Parameterized.class)
public class GoogleHadoopFileSystemTest extends GoogleHadoopFileSystemIntegrationTest {

  private LoggingInterceptor mockInterceptor;
  private StreamHandler testLogHandler;
  private Logger ghfsLogger;

  @Before
  public void before() throws IOException {
    // Disable logging.
    // Normally you would need to keep a strong reference to any logger used for
    // configuration, but the "root" logger is always present.
    Logger.getLogger("").setLevel(Level.OFF);

    super.ghfs = createInMemoryGoogleHadoopFileSystem();

    postCreateInit();
  }

  @After
  public void after() throws IOException {
    if (mockInterceptor != null) {
      // Ensure handler is removed even if test fails, to not affect other tests
      Logger.getLogger("").removeHandler(mockInterceptor);
      mockInterceptor = null;
    }
    if (testLogHandler != null) {
      assertThat(ghfsLogger).isNotNull();
      ghfsLogger.removeHandler(testLogHandler);
      ghfsLogger.setLevel(Level.OFF);
      testLogHandler = null;
      ghfsLogger = null;
    }
  }

  @Test
  public void verifyHadoopPath() throws Exception {
    GoogleHadoopFileSystem eagerFs = createInMemoryGoogleHadoopFileSystem();
    String fileNameWithColon = "empty:file";
    eagerFs.create(new Path(/* schema= */ null, /* authority= */ null, fileNameWithColon)).close();
    FileStatus[] fileStatus =
        eagerFs.listStatus(new Path(GoogleHadoopFileSystemTestHelper.IN_MEMORY_TEST_BUCKET));
    assertThat(fileStatus).hasLength(1);
    assertThat(fileStatus[0].getPath().getName()).isEqualTo(fileNameWithColon);
  }

  @Test
  public void testVersionString() {
    assertThat(GoogleHadoopFileSystem.VERSION).isNotNull();
    assertThat(GoogleHadoopFileSystem.UNKNOWN_VERSION.equals(GoogleHadoopFileSystem.VERSION))
        .isFalse();
  }

  @Test
  @SuppressWarnings("CheckReturnValue")
  public void lazyInitialization_succeeds_withInvalidCredentialsConfiguration() throws Exception {
    new GoogleHadoopFileSystem();
    Configuration lazyConf = new Configuration();
    lazyConf.setBoolean("fs.gs.lazy.init.enable", true);
    lazyConf.set("fs.gs.auth.service.account.json.keyfile", "non-existent.json");
    lazyConf.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);
    GoogleHadoopFileSystem lazyFs = new GoogleHadoopFileSystem();

    lazyFs.initialize(new URI("gs://test-non-existent/"), lazyConf);
    lazyFs.close();
  }

  @Test
  public void lazyInitialization_deleteCall_fails_withInvalidCredentialsConfiguration()
      throws Exception {
    Configuration lazyConf = new Configuration();
    lazyConf.setBoolean("fs.gs.lazy.init.enable", true);
    lazyConf.setEnum("fs.gs.auth.type", AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
    lazyConf.set("fs.gs.auth.service.account.json.keyfile", "non-existent.json");
    lazyConf.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);
    GoogleHadoopFileSystem lazyFs = new GoogleHadoopFileSystem();

    lazyFs.initialize(new URI("gs://test-non-existent"), lazyConf);

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> lazyFs.delete(new Path("gs://test-non-existent/dir"), false));

    assertThat(exception).hasMessageThat().isEqualTo("Failed to create GCS FS");
    assertThat(exception).hasCauseThat().isInstanceOf(FileNotFoundException.class);
    assertThat(exception)
        .hasCauseThat()
        .hasMessageThat()
        .isAnyOf(
            "non-existent.json (No such file or directory)",
            "non-existent.json (The system cannot find the file specified)");

    lazyFs.close();
  }

  @Test
  @SuppressWarnings("CheckReturnValue")
  public void eagerInitialization_fails_withInvalidCredentialsConfiguration() {
    new GoogleHadoopFileSystem();
    Configuration eagerConf = new Configuration();
    eagerConf.setBoolean("fs.gs.lazy.init.enable", false);
    eagerConf.setEnum("fs.gs.auth.type", AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
    eagerConf.set("fs.gs.auth.service.account.json.keyfile", "non-existent.json");
    eagerConf.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);
    FileSystem eagerFs = new GoogleHadoopFileSystem();

    FileNotFoundException exception =
        assertThrows(
            FileNotFoundException.class,
            () -> eagerFs.initialize(new URI("gs://test-non-existent"), eagerConf));

    assertThat(exception)
        .hasMessageThat()
        .isAnyOf(
            "non-existent.json (No such file or directory)",
            "non-existent.json (The system cannot find the file specified)");
  }

  @Test
  public void read_throws_exception() throws Exception {
    String rootBucketName = ghfsHelper.getUniqueBucketName("read-throws-exception");
    URI initUri = new Path("gs://" + rootBucketName).toUri();
    GoogleCloudStorageFileSystem fakeGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            CustomInMemoryGoogleCloudStorage::new,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(fakeGcsFs);
    fs.initialize(initUri, new Configuration());

    try (FSDataInputStream inputStream = fs.open(new Path("read-throws-exception-file"))) {
      IOException exception =
          assertThrows(IOException.class, () -> inputStream.read(new byte[2], 0, 1));
      assertThat(exception)
          .hasMessageThat()
          .isEqualTo("read_throws_exception test : read call throws exception");
    }
  }

  @Test
  public void read_single_byte_throws_exception() throws Exception {
    String rootBucketName = ghfsHelper.getUniqueBucketName("read-throws-exception");
    URI initUri = new Path("gs://" + rootBucketName).toUri();
    GoogleCloudStorageFileSystem fakeGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            CustomInMemoryGoogleCloudStorage::new,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(fakeGcsFs);
    fs.initialize(initUri, new Configuration());

    try (FSDataInputStream inputStream = fs.open(new Path("read-throws-exception-file"))) {
      IOException exception = assertThrows(IOException.class, () -> inputStream.read());
      assertThat(exception)
          .hasMessageThat()
          .isEqualTo("read_throws_exception test : read call throws exception");
    }
  }

  // -----------------------------------------------------------------
  // Tests that exercise behavior defined in HdfsBehavior.
  // -----------------------------------------------------------------

  /** Validates {@link GoogleHadoopFileSystem#rename(Path, Path)}. */
  @Test
  @Override
  public void testRename() throws Exception {
    renameHelper(
        new HdfsBehavior() {
          /**
           * Returns the {@link MethodOutcome} of trying to rename an existing file into the root
           * directory.
           */
          @Override
          public MethodOutcome renameFileIntoRootOutcome() {
            return new MethodOutcome(MethodOutcome.Type.RETURNS_TRUE);
          }
        });
  }

  @Test
  public void testRenameDirectory_rejectsPathTraversalObject() throws Exception {
    for (boolean moveEnabled : new boolean[] {true, false}) {
      GoogleCloudStorageFileSystem memoryGcsFs =
          new GoogleCloudStorageFileSystemImpl(
              InMemoryGoogleCloudStorage::new,
              GoogleCloudStorageFileSystemOptions.builder()
                  .setCloudStorageOptions(
                      getInMemoryGoogleCloudStorageOptions().toBuilder()
                          .setMoveOperationEnabled(moveEnabled)
                          .build())
                  .build());
      try (GoogleHadoopFileSystem myghfs = new GoogleHadoopFileSystem(memoryGcsFs)) {
        URI initUri = new URI("gs://traversal-ghfs-bucket-" + moveEnabled);
        myghfs.initialize(initUri, new Configuration());
        myghfs.mkdirs(new Path(initUri));
        String bucket = myghfs.getUri().getAuthority();

        try (WritableByteChannel ch =
            myghfs.getGcsFs().getGcs().create(new StorageResourceId(bucket, "staging/legit.txt"))) {
          ch.write(ByteBuffer.wrap("legit".getBytes(UTF_8)));
        }
        try (WritableByteChannel ch =
            myghfs.getGcsFs().getGcs().create(new StorageResourceId(bucket, "victim/existing"))) {
          ch.write(ByteBuffer.wrap("ORIGINAL".getBytes(UTF_8)));
        }
        try (WritableByteChannel ch =
            myghfs
                .getGcsFs()
                .getGcs()
                .create(new StorageResourceId(bucket, "staging/../victim/existing"))) {
          ch.write(ByteBuffer.wrap("ATTACKER".getBytes(UTF_8)));
        }

        boolean renamed =
            myghfs.rename(
                new Path("gs://" + bucket + "/staging"), new Path("gs://" + bucket + "/final"));

        assertThat(renamed).isFalse();
        assertThat(
                myghfs
                    .getGcsFs()
                    .getGcs()
                    .getItemInfo(new StorageResourceId(bucket, "final/legit.txt"))
                    .exists())
            .isFalse();
        try (SeekableByteChannel ch =
            myghfs
                .getGcsFs()
                .getGcs()
                .open(
                    new StorageResourceId(bucket, "victim/existing"),
                    GoogleCloudStorageReadOptions.DEFAULT)) {
          ByteBuffer buf = ByteBuffer.allocate((int) ch.size());
          while (buf.hasRemaining()) {
            if (ch.read(buf) == -1) {
              break;
            }
          }
          assertThat(new String(buf.array(), UTF_8)).isEqualTo("ORIGINAL");
        }
      }
    }
  }

  @Test
  public void testListStatusAndGlobStatus_dotSegmentErrorContractAndModeConsistency()
      throws Exception {
    for (String globAlgo : new String[] {"CONCURRENT", "FLAT", "DEFAULT"}) {
      GoogleCloudStorageFileSystem memoryGcsFs =
          new GoogleCloudStorageFileSystemImpl(
              InMemoryGoogleCloudStorage::new,
              GoogleCloudStorageFileSystemOptions.builder()
                  .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                  .build());
      try (GoogleHadoopFileSystem myghfs = new GoogleHadoopFileSystem(memoryGcsFs)) {
        Configuration conf = new Configuration();
        conf.set("fs.gs.glob.algorithm", globAlgo);
        URI initUri = new URI("gs://glob-dot-bucket-" + globAlgo.toLowerCase());
        myghfs.initialize(initUri, conf);
        myghfs.mkdirs(new Path(initUri));
        String bucket = myghfs.getUri().getAuthority();

        try (WritableByteChannel ch =
            myghfs
                .getGcsFs()
                .getGcs()
                .create(new StorageResourceId(bucket, "globroot/good/a.txt"))) {
          ch.write(ByteBuffer.wrap("GOOD".getBytes(UTF_8)));
        }
        try (WritableByteChannel ch =
            myghfs
                .getGcsFs()
                .getGcs()
                .create(new StorageResourceId(bucket, "globroot/bad/../evil.txt"))) {
          ch.write(ByteBuffer.wrap("ATTACKER".getBytes(UTF_8)));
        }

        URI badUri = new URI("gs", bucket, "/globroot/bad/../evil.txt", null, null);
        assertThat(assertThrows(IllegalArgumentException.class, () -> myghfs.getHadoopPath(badUri)))
            .hasMessageThat()
            .contains("must not contain '.' or '..' path segments");

        // Remote GCS dot-segment objects surface as checked IOException on FileSystem APIs.
        Path badDirPath = new Path("gs://" + bucket + "/globroot/bad");
        assertThat(assertThrows(IOException.class, () -> myghfs.listStatus(badDirPath)))
            .hasMessageThat()
            .contains("must not contain '.' or '..' path segments");

        // Matching glob descending into poisoned directory throws IOException across all modes.
        Path wildcardGlob = new Path("gs://" + bucket + "/globroot/*/*.txt");
        assertThat(assertThrows(IOException.class, () -> myghfs.globStatus(wildcardGlob)))
            .hasMessageThat()
            .contains("must not contain '.' or '..' path segments");

        // Unrelated sibling dot-segment prefix does not break glob targeting a clean directory.
        FileStatus[] goodMatches =
            myghfs.globStatus(new Path("gs://" + bucket + "/globroot/{good}/*.txt"));
        assertThat(goodMatches).hasLength(1);
        assertThat(goodMatches[0].getPath().toString())
            .isEqualTo("gs://" + bucket + "/globroot/good/a.txt");
      }
    }
  }

  @Test
  public void testPercentEncodedDotSegments_rejectedInGetGcsPathCreateAndRename() throws Exception {
    try (FileSystem localFs = createInMemoryGoogleHadoopFileSystem()) {
      GoogleHadoopFileSystem myghfs = (GoogleHadoopFileSystem) localFs;
      String bucket = myghfs.getUri().getAuthority();
      Path srcFile = new Path("gs://" + bucket + "/src_file.txt");
      try (FSDataOutputStream out = myghfs.create(srcFile)) {
        out.write("hello".getBytes(UTF_8));
      }
      myghfs.mkdirs(new Path("gs://" + bucket + "/staging"));

      Path encodedDotDotDst = new Path(URI.create("gs://" + bucket + "/staging/%2e%2e"));
      Path encodedDotFile = new Path(URI.create("gs://" + bucket + "/staging/%2e/f"));

      assertThat(
              assertThrows(
                  IllegalArgumentException.class, () -> myghfs.getGcsPath(encodedDotDotDst)))
          .hasMessageThat()
          .contains("must not contain '.' or '..' path segments");
      assertThat(assertThrows(IllegalArgumentException.class, () -> myghfs.create(encodedDotFile)))
          .hasMessageThat()
          .contains("must not contain '.' or '..' path segments");
      assertThat(
              assertThrows(
                  IllegalArgumentException.class, () -> myghfs.rename(srcFile, encodedDotDotDst)))
          .hasMessageThat()
          .contains("must not contain '.' or '..' path segments");
    }
  }

  @Test
  public void testGetHadoopPathAndRoundTrip_validDotsColonsBackslashesAndBucketWithoutSlash()
      throws Exception {
    try (FileSystem localFs = createInMemoryGoogleHadoopFileSystem()) {
      GoogleHadoopFileSystem myghfs = (GoogleHadoopFileSystem) localFs;
      String bucket = myghfs.getUri().getAuthority();

      // Bucket URI without trailing slash returns fsRoot instead of throwing NPE/IAE.
      assertThat(myghfs.getHadoopPath(new URI("gs://" + bucket)))
          .isEqualTo(new Path(myghfs.getUri()));

      String[] validObjectNames = {
        "dir/.hidden",
        "dir/..leading",
        "dir/trailing..",
        "dir/part:001.parquet",
        "dir/2026-11-20T04:00:00Z.parquet",
        "dir/%2e%2e/literal.txt",
        "dir/query?a=1#frag",
        "dir/my file.txt",
        "dir/staging\\..\\literal_backslash",
        "dir/c:\\..\\literal_drive",
      };

      for (String obj : validObjectNames) {
        try (WritableByteChannel ch =
            myghfs.getGcsFs().getGcs().create(new StorageResourceId(bucket, obj))) {
          ch.write(ByteBuffer.wrap(("payload:" + obj).getBytes(UTF_8)));
        }
        URI gcsUri = UriPaths.fromStringPathComponents(bucket, obj, false);
        Path hadoopPath = myghfs.getHadoopPath(gcsUri);
        assertThat(myghfs.getGcsPath(hadoopPath)).isEqualTo(gcsUri);
        try (FSDataInputStream in = myghfs.open(hadoopPath)) {
          byte[] bytes = in.readAllBytes();
          assertThat(new String(bytes, UTF_8)).isEqualTo("payload:" + obj);
        }
      }

      FileStatus[] listed = myghfs.listStatus(new Path("gs://" + bucket + "/dir"));
      assertThat(listed.length).isAtLeast(9);
    }
  }

  @Test
  public void testCouldUseFlatGlob() throws IOException {
    try (GoogleHadoopFileSystem lazyFs = new InMemoryGoogleHadoopFileSystem()) {
      assertThat(lazyFs.couldUseFlatGlob(new Path("gs://**/test/"))).isFalse();
    }
  }

  @Test
  public void testTrimToPrefixWithoutGlob() {
    GoogleHadoopFileSystem lazyFs = new GoogleHadoopFileSystem();
    lazyFs.trimToPrefixWithoutGlob("gs://**/test");
    assertThat(lazyFs.trimToPrefixWithoutGlob("gs://**/test")).isEqualTo("gs://");
  }

  @Override
  @Test
  public void testGetGcsPath() throws URISyntaxException {
    GoogleHadoopFileSystem myghfs = (GoogleHadoopFileSystem) ghfs;
    URI gcsPath = new URI("gs://" + myghfs.getUri().getAuthority() + "/dir/obj");
    assertThat(myghfs.getGcsPath(new Path(gcsPath))).isEqualTo(gcsPath);
  }

  @Test
  public void testGetDefaultPortIndicatesPortsAreNotUsed() throws Exception {
    Configuration config = new Configuration();
    config.setEnum("fs.gs.auth.type", AuthenticationType.ACCESS_TOKEN_PROVIDER);
    config.setClass(
        "fs.gs.auth.access.token.provider",
        TestingAccessTokenProvider.class,
        AccessTokenProvider.class);
    config.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);
    URI gsUri = new URI("gs://foobar/");

    GoogleHadoopFileSystem ghfs = new GoogleHadoopFileSystem();
    ghfs.initialize(gsUri, config);

    assertThat(ghfs.getDefaultPort()).isEqualTo(-1);
  }

  @Test
  public void testFileOpenWithStatus() throws Exception {
    URI bucketName = new URI("gs://read-test-bucket/");
    URI failureBucketName = new URI("gs://read-test-bucket-other/");

    FileInfo fileInfo =
        FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId(bucketName.getAuthority(), "bar/test/object"),
                /* creationTime= */ 10L,
                /* modificationTime= */ 15L,
                /* size= */ 200L,
                "text/plain",
                /* contentEncoding= */ "lzma",
                /* metadata= */ ImmutableMap.of("foo-meta", new byte[] {5, 66, 56}),
                /* contentGeneration= */ 312432L,
                /* metaGeneration= */ 2L,
                /* verificationAttributes= */ null));

    GoogleHadoopFileStatus fileStatus =
        new GoogleHadoopFileStatus(
            fileInfo, new Path(fileInfo.getPath()), 1, 2, FsPermission.getFileDefault(), "foo");
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem()) {
      fs.initialize(bucketName, new Configuration());
      fs.open(fileStatus);

      fs.initialize(failureBucketName, new Configuration());

      IllegalArgumentException exception =
          assertThrows(IllegalArgumentException.class, () -> fs.open(fileStatus));
      assertThat(exception.getMessage())
          .isEqualTo(
              "Wrong bucket: read-test-bucket, in path: gs://read-test-bucket/bar/test/object, expected bucket: read-test-bucket-other");
    }
  }

  @Test
  public void testFileOpenWithStatusInvalidType() throws Exception {
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem()) {
      fs.initialize(new URI("gs://read-test-bucket/"), new Configuration());

      IllegalArgumentException exception =
          assertThrows(IllegalArgumentException.class, () -> fs.open(new FileStatus()));
      assertThat(exception.getMessage())
          .isEqualTo(
              "Expected status to be of type GoogleHadoopFileStatus, but found class org.apache.hadoop.fs.FileStatus");
    }
  }

  @Test
  public void testTotalTimeStatistics() throws IOException {
    GhfsGlobalStorageStatistics stats = new GhfsGlobalStorageStatistics();
    stats.updateStats(STREAM_READ_OPERATIONS, 10, 100, 200, 10, new Object());
    stats.addTotalTimeStatistic(STREAM_READ_OPERATIONS.getSymbol() + "_duration");
    assertThat(stats.getLong(STREAM_READ_OPERATIONS.getSymbol() + "_duration")).isEqualTo(200);

    stats.updateStats(STREAM_WRITE_OPERATIONS, 10, 100, 200, 10, new Object());
    stats.addTotalTimeStatistic(STREAM_WRITE_OPERATIONS.getSymbol() + "_duration");
    assertThat(stats.getLong(STREAM_WRITE_OPERATIONS.getSymbol() + "_duration")).isEqualTo(200);
  }

  @Test
  public void close_whenCloudLoggingEnabled_loggingInterceptorIsClosedAndRemoved()
      throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(GoogleHadoopFileSystemConfiguration.GCS_CLOUD_LOGGING_ENABLE.getKey(), true);
    // Provide credentials config to satisfy initialize()
    conf.setEnum("fs.gs.auth.type", AuthenticationType.ACCESS_TOKEN_PROVIDER);
    conf.setClass(
        "fs.gs.auth.access.token.provider",
        TestingAccessTokenProvider.class,
        AccessTokenProvider.class);
    conf.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);

    LoggingInterceptor mockInterceptor = mock(LoggingInterceptor.class);
    // Anonymous subclass to inject the mock
    GoogleHadoopFileSystem fs =
        new GoogleHadoopFileSystem() {
          @Override
          LoggingInterceptor createLoggingInterceptor(
              GoogleCredentials credentials, String suffix) {
            // Return our mock instead of a real one
            return mockInterceptor;
          }
        };

    try {
      fs.initialize(new URI("gs://foobar/"), conf);

      // Verify handler was added
      Logger rootLogger = Logger.getLogger("");
      assertThat(Arrays.asList(rootLogger.getHandlers())).contains(mockInterceptor);

      fs.close();

      // Verify close was called and handler was removed
      verify(mockInterceptor, times(1)).close();
      assertThat(Arrays.asList(rootLogger.getHandlers())).doesNotContain(mockInterceptor);
    } finally {
      // Ensure handler is removed even if test fails, to not affect other tests
      Logger.getLogger("").removeHandler(mockInterceptor);
    }
  }

  @Test
  public void
      close_whenCloudLoggingEnabled_loggingInterceptorCloseFails_exceptionIsLoggedAndNotThrown()
          throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(GoogleHadoopFileSystemConfiguration.GCS_CLOUD_LOGGING_ENABLE.getKey(), true);
    // Provide credentials config to satisfy initialize()
    conf.setEnum("fs.gs.auth.type", AuthenticationType.ACCESS_TOKEN_PROVIDER);
    conf.setClass(
        "fs.gs.auth.access.token.provider",
        TestingAccessTokenProvider.class,
        AccessTokenProvider.class);
    conf.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);

    mockInterceptor = mock(LoggingInterceptor.class);
    doThrow(new RuntimeException("Close failed!")).when(mockInterceptor).close();

    // Setup log capturing
    ghfsLogger = Logger.getLogger(GoogleHadoopFileSystem.class.getName());
    ghfsLogger.setLevel(Level.ALL);
    ByteArrayOutputStream logOutput = new ByteArrayOutputStream();
    testLogHandler =
        new StreamHandler(
            logOutput,
            new Formatter() {
              @Override
              public String format(LogRecord record) {
                return record.getMessage() + "\n";
              }
            });
    ghfsLogger.addHandler(testLogHandler);

    // Anonymous subclass to inject the mock
    GoogleHadoopFileSystem fs =
        new GoogleHadoopFileSystem() {
          @Override
          LoggingInterceptor createLoggingInterceptor(
              GoogleCredentials credentials, String suffix) {
            // Return our mock instead of a real one
            return mockInterceptor;
          }
        };

    fs.initialize(new URI("gs://foobar/"), conf);

    // Verify handler was added
    Logger rootLogger = Logger.getLogger("");
    assertThat(Arrays.asList(rootLogger.getHandlers())).contains(mockInterceptor);

    // Close should not throw an exception, even if the interceptor's close fails.
    fs.close();

    // Verify close was called and handler was removed
    verify(mockInterceptor, times(1)).close();
    assertThat(Arrays.asList(rootLogger.getHandlers())).doesNotContain(mockInterceptor);

    // Verify exception was logged
    testLogHandler.flush();
    assertThat(logOutput.toString()).contains("Failed to stop cloud logging service");
  }

  @Test
  public void close_closesAndNullifiesInstrumentation() throws Exception {
    // Get the instrumentation field
    java.lang.reflect.Field instrumentationField =
        GoogleHadoopFileSystem.class.getDeclaredField("instrumentation");
    instrumentationField.setAccessible(true);

    // Assert that instrumentation is not null before close
    assertThat(instrumentationField.get(ghfs)).isNotNull();

    // Close the file system
    ghfs.close();

    // Assert that instrumentation is null after close
    assertThat(instrumentationField.get(ghfs)).isNull();
  }

  @Test
  public void blockSize_sizeSuffix() throws Exception {
    Configuration config = new Configuration();
    config.set(BLOCK_SIZE.getKey(), "128m");
    config.setBoolean("fs.gs.lazy.init.enable", true);
    config.setEnum(GCS_CLIENT_TYPE.toString(), storageClientType);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
    fs.initialize(new URI("gs://test-bucket/"), config);
    assertThat(fs.getDefaultBlockSize()).isEqualTo(128 * 1024 * 1024L);
    fs.close();
  }

  // -----------------------------------------------------------------
  // Inherited tests that we suppress because their behavior differs
  // from the base class.
  // -----------------------------------------------------------------
  @Override
  public void testInitializeSuccess() {}

  @Override
  public void testInitializeSucceedsWhenNoProjectIdConfigured() {}

  @Override
  public void testInitializeWithWorkingDirectory() {}

  @Override
  public void testIOExceptionIsThrowAfterClose() {}

  @Override
  public void testFileSystemIsRemovedFromCacheOnClose() {}

  @Override
  public void testConfigurablePermissions() {}

  @Override
  public void testFileStatusUser() {}

  @Override
  public void testCrc32cFileChecksum() {}

  @Override
  public void testMd5FileChecksum() {}

  @Override
  public void testConcurrentCreationWithoutOverwrite_onlyOneSucceeds() {}

  @Override
  public void testInvalidCredentialsFromAccessTokenProvider() {}

  @Override
  public void testImpersonationServiceAccountUsed() {}

  @Override
  public void testImpersonationUserNameIdentifierUsed() {}

  @Override
  public void testImpersonationGroupNameIdentifierUsed() {}

  @Override
  public void testImpersonationUserAndGroupNameIdentifiersUsed() {}

  @Override
  public void testImpersonationServiceAccountAndUserAndGroupNameIdentifierUsed() {}

  @Override
  public void testImpersonationInvalidUserNameIdentifierUsed() {}

  @Override
  public void unauthenticatedAccessToPublicBuckets_fsGsProperties() {}

  @Override
  public void unauthenticatedAccessToPublicBuckets_googleCloudProperties() {}

  @Override
  public void testInitializeCompatibleWithHadoopCredentialProvider() {}

  @Override
  public void testRenameHnBucket() {}

  @Override
  public void testRenameWithMoveDisabled() {}

  @Override
  public void testGcsJsonAPIMetrics() {}

  @Override
  public void testGcsThreadLocalMetrics() {}

  @Override
  public void multiThreadTest() {}

  /* Custom InMemoryGoogleCloudStorage object which throws exception when reading */
  private class CustomInMemoryGoogleCloudStorage extends InMemoryGoogleCloudStorage {
    private IOException exceptionThrown =
        new IOException("read_throws_exception test : read call throws exception");

    CustomInMemoryGoogleCloudStorage(GoogleCloudStorageOptions storageOptions) {
      super(storageOptions);
    }

    @Override
    public SeekableByteChannel open(
        GoogleCloudStorageItemInfo itemInfo, GoogleCloudStorageReadOptions readOptions) {
      return returnChannel();
    }

    public SeekableByteChannel returnChannel() {
      return new SeekableByteChannel() {
        private long position = 0;
        private boolean isOpen = true;

        @Override
        public long position() {
          return position;
        }

        @CanIgnoreReturnValue
        @Override
        public SeekableByteChannel position(long newPosition) {
          position = newPosition;
          return this;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
          throw exceptionThrown;
        }

        @Override
        public long size() throws IOException {
          throw exceptionThrown;
        }

        @Override
        public SeekableByteChannel truncate(long size) {
          throw new UnsupportedOperationException("Cannot mutate read-only channel");
        }

        @Override
        public int write(ByteBuffer src) {
          throw new UnsupportedOperationException("Cannot mutate read-only channel");
        }

        @Override
        public void close() {
          isOpen = false;
        }

        @Override
        public boolean isOpen() {
          return isOpen;
        }
      };
    }
  }

  @Override
  public void testHnBucketRecursiveDeleteOperationOnDirectory() {}

  @Override
  public void testHnBucketRecursiveDeleteOperationOnBucket() {}

  @Override
  public void testHnBucketNonRecursiveDeleteOperation() {}

  @Override
  public void testHnBucketDeleteOperationOnNonExistingFolder() {}

  @Override
  public void testGetFileStatusWithHint() {}

  @Test
  public void hasPathCapability_listStatusStartingFrom_onStandardBucket_returnsTrue()
      throws Exception {
    Path standardPath = new Path("gs://" + ghfs.getUri().getAuthority() + "/dir");
    assertThat(ghfs.hasPathCapability(standardPath, "fs.gs.capability.liststatus.starting.from"))
        .isTrue();
  }

  @Test
  public void hasPathCapability_listStatusStartingFrom_onHnsBucket_returnsFalse() throws Exception {
    URI initUri = new Path("gs://hns-bucket").toUri();
    GoogleCloudStorageFileSystem fakeGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            (gcsOptions) ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public boolean isHnBucket(URI src) {
                    return true;
                  }
                },
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build());
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(fakeGcsFs)) {
      fs.initialize(initUri, new Configuration());

      Path hnsPath = new Path("gs://hns-bucket/dir");
      assertThat(fs.hasPathCapability(hnsPath, "fs.gs.capability.liststatus.starting.from"))
          .isFalse();
    }
  }

  @Test
  public void hasPathCapability_listStatusStartingFrom_fsClosed_returnsFalse() throws Exception {
    URI initUri = new Path("gs://hns-bucket").toUri();
    GoogleCloudStorageFileSystem fakeGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            (gcsOptions) ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public boolean isHnBucket(URI src) {
                    return false;
                  }
                },
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(fakeGcsFs);
    fs.initialize(initUri, new Configuration());
    Path hnsPath = new Path("gs://non-hns-bucket/dir");
    fs.close();

    // even on non hns bucket, if file system is closed capability is disabled.
    assertThat(fs.hasPathCapability(hnsPath, "fs.gs.capability.liststatus.starting.from"))
        .isFalse();
  }

  @Test
  public void close_canBeCalledMultipleTimes() throws Exception {
    // Close the file system
    ghfs.close();
    // Close again - should not throw.
    ghfs.close();
  }

  @Test
  public void initialize_downscopedTokensAndAnalyticsCoreEnabled_throwsIOException()
      throws Exception {
    Configuration config = accessTokenProviderConfig(DownscopedAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    IOException exception =
        assertThrows(IOException.class, () -> fs.initialize(new URI("gs://foobar/"), config));

    assertThat(exception).hasMessageThat().contains("fs.gs.analytics.core.enable");
  }

  @Test
  public void initialize_downscopedTokensAndAnalyticsCoreWriteEnabled_throwsIOException()
      throws Exception {
    Configuration config = accessTokenProviderConfig(DownscopedAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.write.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    IOException exception =
        assertThrows(IOException.class, () -> fs.initialize(new URI("gs://foobar/"), config));

    assertThat(exception).hasMessageThat().contains("fs.gs.analytics.core.write.enable");
  }

  @Test
  public void initialize_downscopedTokensAndAnalyticsCoreEnabled_namesTheAccessTokenType()
      throws Exception {
    Configuration config = accessTokenProviderConfig(DownscopedAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    IOException exception =
        assertThrows(IOException.class, () -> fs.initialize(new URI("gs://foobar/"), config));

    assertThat(exception).hasMessageThat().contains("DOWNSCOPED");
  }

  @Test
  public void initialize_downscopedTokensAndAnalyticsCoreDisabled_succeeds() throws Exception {
    Configuration config = accessTokenProviderConfig(DownscopedAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", false);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    assertThat(fs.isAnalyticsCoreEnabled()).isFalse();
  }

  @Test
  public void initialize_genericTokensAndAnalyticsCoreEnabled_succeeds() throws Exception {
    Configuration config = accessTokenProviderConfig(TestingAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    assertThat(fs.isAnalyticsCoreEnabled()).isTrue();
  }

  @Test
  public void initialize_analyticsCoreEnabled_defaultClientType_usesHttpProtocol()
      throws Exception {
    Configuration config = accessTokenProviderConfig(TestingAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    GcsClientOptions clientOptions = analyticsCoreClientOptions(fs);
    assertThat(clientOptions.getProtocol()).isEqualTo(Protocol.HTTP);
    assertThat(clientOptions.getGcsRetryOptions().hasOverrides()).isFalse();
    fs.close();
  }

  @Test
  public void initialize_analyticsCoreEnabled_httpClientHonorsMaxRetryConfig() throws Exception {
    Configuration config = accessTokenProviderConfig(TestingAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    config.setInt("fs.gs.http.max.retry", 3);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    GcsRetryOptions retryOptions = analyticsCoreClientOptions(fs).getGcsRetryOptions();
    assertThat(retryOptions.getMaxAttempts()).isEqualTo(Optional.of(4));
    assertThat(retryOptions.getTotalTimeout())
        .isEqualTo(
            Optional.of(
                Duration.ofMillis(AnalyticsCoreConfigMapper.APIARY_MAX_RETRY_ELAPSED_TIME_MS)));
    assertThat(retryOptions.getInitialRetryDelay()).isEqualTo(Optional.empty());
    fs.close();
  }

  @Test
  public void initialize_analyticsCoreEnabled_storageClient_usesGrpcProtocol() throws Exception {
    Configuration config = accessTokenProviderConfig(TestingAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    config.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    GcsClientOptions clientOptions = analyticsCoreClientOptions(fs);
    assertThat(clientOptions.getProtocol()).isEqualTo(Protocol.GRPC);
    assertThat(clientOptions.getGcsWriteOptions().isBidiWriteEnabled()).isFalse();
    assertThat(clientOptions.getGcsRetryOptions().hasOverrides()).isFalse();
    fs.close();
  }

  @Test
  public void initialize_analyticsCoreEnabled_storageClientWithBidi_usesBidiProtocol()
      throws Exception {
    Configuration config = accessTokenProviderConfig(TestingAccessTokenProvider.class);
    config.setBoolean("fs.gs.analytics.core.write.enable", true);
    config.setEnum(GCS_CLIENT_TYPE.getKey(), ClientType.STORAGE_CLIENT);
    config.setBoolean("fs.gs.bidi.enable", true);
    config.setBoolean("fs.gs.bidi.finalize.on.close", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    GcsClientOptions clientOptions = analyticsCoreClientOptions(fs);
    assertThat(clientOptions.getProtocol()).isEqualTo(Protocol.BIDI);
    assertThat(clientOptions.getGcsWriteOptions().isBidiWriteEnabled()).isTrue();
    assertThat(clientOptions.getGcsWriteOptions().isBidiFinalizeOnClose()).isTrue();
    assertThat(clientOptions.getGcsRetryOptions().hasOverrides()).isFalse();
    fs.close();
  }

  @Test
  public void initialize_unauthenticatedAndAnalyticsCoreEnabled_succeeds() throws Exception {
    Configuration config = new Configuration();
    config.setEnum("fs.gs.auth.type", AuthenticationType.UNAUTHENTICATED);
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    assertThat(fs.getAnalyticsCoreGcsFs().getFileSystemOptions().getGcsAuthOptions().getAuthType())
        .isEqualTo(Optional.of(AuthType.UNAUTHENTICATED));
    fs.close();
  }

  @Test
  public void initialize_delegationTokenBindingAndAnalyticsCoreEnabled_usesBindingCredentials()
      throws Exception {
    Configuration config = new Configuration();
    config.setClass(
        "fs.gs.delegation.token.binding",
        TestDelegationTokenBindingImpl.class,
        AbstractDelegationTokenBinding.class);
    config.set(
        TestDelegationTokenBindingImpl.TestAccessTokenProviderImpl.TOKEN_CONFIG_PROPERTY_NAME,
        "test-token");
    // Analytics Core would fail on this keyfile if it built the credentials itself.
    config.setEnum("fs.gs.auth.type", AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
    config.set("fs.gs.auth.service.account.json.keyfile", "/missing/dir/missing-key.json");
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    fs.initialize(new URI("gs://foobar/"), config);

    assertThat(fs.getAnalyticsCoreGcsFs().getFileSystemOptions().getGcsAuthOptions().getAuthType())
        .isEqualTo(Optional.empty());
    fs.close();
  }

  @Test
  public void initialize_missingKeyfileAndAnalyticsCoreEnabled_throwsIOException()
      throws Exception {
    Configuration config = new Configuration();
    config.setEnum("fs.gs.auth.type", AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
    config.set("fs.gs.auth.service.account.json.keyfile", "/missing/dir/missing-key.json");
    config.setBoolean("fs.gs.analytics.core.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    IOException exception =
        assertThrows(IOException.class, () -> fs.initialize(new URI("gs://foobar/"), config));

    assertThat(exception).hasMessageThat().contains("missing-key.json");
    assertThat(exception.getSuppressed()).hasLength(1);
    assertThat(exception.getSuppressed()[0]).hasCauseThat().isSameInstanceAs(exception);
  }

  private static GcsClientOptions analyticsCoreClientOptions(GoogleHadoopFileSystem fs) {
    assertThat(fs.getAnalyticsCoreGcsFs()).isNotNull();
    return fs.getAnalyticsCoreGcsFs().getFileSystemOptions().getGcsClientOptions();
  }

  private static Configuration accessTokenProviderConfig(
      Class<? extends AccessTokenProvider> provider) {
    Configuration config = new Configuration();
    config.setEnum("fs.gs.auth.type", AuthenticationType.ACCESS_TOKEN_PROVIDER);
    config.setClass("fs.gs.auth.access.token.provider", provider, AccessTokenProvider.class);
    return config;
  }

  @Test
  public void invocationId_isClearedAfterEveryFileSystemOperation() throws Exception {
    Path dir = new Path(ghfs.getWorkingDirectory(), "invocationId_isCleared");
    Path file = new Path(dir, "file");

    ghfs.mkdirs(dir);
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    try (FSDataOutputStream out = ghfs.create(file)) {
      out.write(new byte[] {1, 2, 3});
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    ghfs.getFileStatus(file);
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    ghfs.listStatus(dir);
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    ghfs.globStatus(new Path(dir, "*"));
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    try (FSDataInputStream in = ghfs.open(file)) {
      assertThat(in.read()).isEqualTo(1);
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    try (FSDataOutputStream out = ghfs.append(file)) {
      out.write(new byte[] {4});
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    Path otherFile = new Path(dir, "other");
    createFile(otherFile, new byte[] {5});
    ghfs.concat(file, new Path[] {otherFile});
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    ghfs.delete(dir, /* recursive= */ true);
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();
  }

  @Test
  public void inputStreamOperations_useInvocationIdOfOpenCall() throws Exception {
    Path dir = new Path(ghfs.getWorkingDirectory(), "inputStream_invocationId");
    Path file = new Path(dir, "file");
    Path otherFile = new Path(dir, "other");
    ghfs.mkdirs(dir);
    createFile(file, new byte[] {1, 2, 3, 4, 5});
    createFile(otherFile, new byte[] {9});

    try (LogCapture logs = new LogCapture(GoogleHadoopFSInputStream.class)) {
      FSDataInputStream in = ghfs.open(file);
      String openId = logs.invocationIdOf("GoogleHadoopFSInputStream(gcsPath:");
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();

      ghfs.getFileStatus(otherFile);

      in.seek(2);
      assertThat(logs.invocationIdOf("seek(2)")).isEqualTo(openId);
      assertThat(in.read()).isEqualTo(3);
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();

      in.close();
      assertThat(logs.invocationIdOf("close(): ")).isEqualTo(openId);
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
  }

  @Test
  public void openFileWithStatus_streamCreatedOnPoolThread_usesInvocationIdOfOpenCall()
      throws Exception {
    Path dir = new Path(ghfs.getWorkingDirectory(), "openFileWithStatus_invocationId");
    Path file = new Path(dir, "file");
    ghfs.mkdirs(dir);
    createFile(file, new byte[] {1, 2, 3});
    FileStatus status = ghfs.getFileStatus(file);

    try (LogCapture fsLogs = new LogCapture(GoogleHadoopFileSystem.class);
        LogCapture streamLogs = new LogCapture(GoogleHadoopFSInputStream.class)) {
      FSDataInputStream in = ghfs.openFile(file).withFileStatus(status).build().get();
      String openId = fsLogs.invocationIdOf("Path to be opened:");

      assertThat(streamLogs.invocationIdOf("GoogleHadoopFSInputStream(gcsPath:")).isEqualTo(openId);
      assertThat(in.read()).isEqualTo(1);
      in.close();
      assertThat(streamLogs.invocationIdOf("close(): ")).isEqualTo(openId);
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
  }

  @Test
  public void outputStreamOperations_useInvocationIdOfCreateCall() throws Exception {
    Path dir = new Path(ghfs.getWorkingDirectory(), "outputStream_invocationId");
    Path file = new Path(dir, "file");
    Path otherFile = new Path(dir, "other");
    ghfs.mkdirs(dir);
    createFile(otherFile, new byte[] {9});

    try (LogCapture logs = new LogCapture(GoogleHadoopOutputStream.class)) {
      FSDataOutputStream out = ghfs.create(file);
      String createId = logs.invocationIdOf("GoogleHadoopOutputStream(gcsPath:");
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();

      ghfs.getFileStatus(otherFile);

      out.write(new byte[] {1, 2, 3});
      out.close();
      assertThat(logs.invocationIdOf("close(): temp tail file")).isEqualTo(createId);
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
    assertThat(ghfs.getFileStatus(file).getLen()).isEqualTo(3);
  }

  private static final class LogCapture implements AutoCloseable {
    private static final Pattern INVOCATION_ID_LOG_LINE =
        Pattern.compile(
            "^\\[(" + Pattern.quote(GCCL_INVOCATION_ID_PREFIX) + "[0-9a-f]{8})\\]: (.*)$");

    private final Logger logger;
    private final Level previousLevel;
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final StreamHandler handler;

    LogCapture(Class<?> loggingClass) {
      this.logger = Logger.getLogger(loggingClass.getName());
      this.previousLevel = logger.getLevel();
      this.handler =
          new StreamHandler(
              output,
              new LoggingFormatter(
                  new Formatter() {
                    @Override
                    public String format(LogRecord logRecord) {
                      return logRecord.getMessage() + "\n";
                    }
                  }));
      handler.setLevel(Level.ALL);
      logger.setLevel(Level.ALL);
      logger.addHandler(handler);
    }

    String invocationIdOf(String part) {
      handler.flush();
      for (String line : output.toString(UTF_8).split("\n")) {
        Matcher matcher = INVOCATION_ID_LOG_LINE.matcher(line);
        if (matcher.matches() && matcher.group(2).contains(part)) {
          return matcher.group(1);
        }
      }
      throw new AssertionError(
          String.format("No log line with an invocation ID contains '%s':%n%s", part, output));
    }

    @Override
    public void close() {
      logger.removeHandler(handler);
      logger.setLevel(previousLevel);
    }
  }

  /** An {@link AccessTokenProvider} that reports issuing downscoped, per-request tokens. */
  public static final class DownscopedAccessTokenProvider implements AccessTokenProvider {

    private Configuration config;

    @Override
    public AccessTokenType getAccessTokenType() {
      return AccessTokenType.DOWNSCOPED;
    }

    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("downscoped-access-token", Instant.now().plusSeconds(600));
    }

    @Override
    public void refresh() {
      // no-op
    }

    @Override
    public void setConf(Configuration config) {
      this.config = config;
    }

    @Override
    public Configuration getConf() {
      return config;
    }
  }

  @Test
  public void openFile_withPlainFileStatus_analyticsCoreEnabled_skipsMetadataLookup()
      throws Exception {
    byte[] content = "plain-status-analytics-core-content".getBytes(UTF_8);
    Configuration config = new Configuration();
    config.setBoolean("fs.gs.analytics.core.enable", true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    fs.initialize(new URI("gs://test-bucket/"), config);
    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(config);
    fs.setAnalyticsCoreGcsFs(spyAcFs);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(content, /* missing= */ false))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    try {
      Path filePath = new Path("gs://test-bucket/dir/data.parquet");
      FileStatus plainStatus =
          new FileStatus(content.length, false, 1, 64 * 1024 * 1024L, 0L, filePath);

      try (FSDataInputStream in = fs.openFile(filePath).withFileStatus(plainStatus).build().get()) {
        assertThat(in.readAllBytes()).isEqualTo(content);
      }

      ArgumentCaptor<GcsFileInfo> fileInfoCaptor = ArgumentCaptor.forClass(GcsFileInfo.class);
      verify(spyAcFs).open(fileInfoCaptor.capture(), any(GcsReadOptions.class));
      GcsFileInfo openedInfo = fileInfoCaptor.getValue();
      assertThat(openedInfo.getUri()).isEqualTo(URI.create("gs://test-bucket/dir/data.parquet"));
      assertThat(openedInfo.getAttributes()).isEmpty();
      assertThat(openedInfo.getItemInfo().getSize()).isEqualTo(content.length);
      assertThat(openedInfo.getItemInfo().getContentGeneration()).isEqualTo(Optional.empty());
      assertThat(openedInfo.getItemInfo().getItemId().getBucketName()).isEqualTo("test-bucket");
      assertThat(openedInfo.getItemInfo().getItemId().getObjectName())
          .isEqualTo(Optional.of("dir/data.parquet"));
      assertThat(openedInfo.getItemInfo().getItemId().getContentGeneration())
          .isEqualTo(Optional.empty());
      verify(spyAcFs, never()).getFileInfoObject(any(GcsItemId.class));
      verify(spyAcFs, never()).getFileInfoObject(any(URI.class));
      verify(spyMemoryGcsFs, never()).getFileInfoObject(any());
      verify(spyMemoryGcsFs, never()).getFileInfo(any());

      LocatedFileStatus locatedStatus = new LocatedFileStatus(plainStatus, null);
      clearInvocations(spyAcFs, spyMemoryGcsFs);
      try (FSDataInputStream in =
          fs.openFile(filePath).withFileStatus(locatedStatus).build().get()) {
        assertThat(in.readAllBytes()).isEqualTo(content);
      }
      verify(spyAcFs).open(any(GcsFileInfo.class), any(GcsReadOptions.class));
      verify(spyMemoryGcsFs, never()).getFileInfoObject(any());
    } finally {
      fs.close();
    }
  }

  @Test
  public void openFile_withZeroBytePlainFileStatus_analyticsCoreEnabled_readsEofAndSeeksZero()
      throws Exception {
    Configuration config = new Configuration();
    config.setBoolean("fs.gs.analytics.core.enable", true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    fs.initialize(new URI("gs://test-bucket/"), config);
    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(config);
    fs.setAnalyticsCoreGcsFs(spyAcFs);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(new byte[0], /* missing= */ false))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    try {
      Path filePath = new Path("gs://test-bucket/dir/empty.parquet");
      FileStatus emptyStatus = new FileStatus(0L, false, 1, 64 * 1024 * 1024L, 0L, filePath);

      try (FSDataInputStream in = fs.openFile(filePath).withFileStatus(emptyStatus).build().get()) {
        in.seek(0L);
        assertThat(in.read()).isEqualTo(-1);
      }
      verify(spyMemoryGcsFs, never()).getFileInfoObject(any());
    } finally {
      fs.close();
    }
  }

  @Test
  public void openFile_withStalePlainFileStatus_analyticsCoreEnabled_failsOnReadWithFNF()
      throws Exception {
    Configuration config = new Configuration();
    config.setBoolean("fs.gs.analytics.core.enable", true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    fs.initialize(new URI("gs://test-bucket/"), config);
    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(config);
    fs.setAnalyticsCoreGcsFs(spyAcFs);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(new byte[0], /* missing= */ true))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    try {
      Path filePath = new Path("gs://test-bucket/dir/stale.parquet");
      FileStatus staleStatus = new FileStatus(128L, false, 1, 64 * 1024 * 1024L, 0L, filePath);

      try (FSDataInputStream in = fs.openFile(filePath).withFileStatus(staleStatus).build().get()) {
        verify(spyMemoryGcsFs, never()).getFileInfoObject(any());
        assertThrows(FileNotFoundException.class, in::read);
      }
    } finally {
      fs.close();
    }
  }

  @Test
  public void openFile_withUnusablePlainFileStatus_analyticsCoreEnabled_fallsBackToMetadataLookup()
      throws Exception {
    byte[] content = "fallback-content".getBytes(UTF_8);
    Configuration config = new Configuration();
    config.setBoolean("fs.gs.analytics.core.enable", true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    fs.initialize(new URI("gs://test-bucket/"), config);
    Path filePath = new Path("gs://test-bucket/dir/file.parquet");
    URI gcsUri = URI.create("gs://test-bucket/dir/file.parquet");
    FileInfo fallbackFileInfo =
        FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId("test-bucket", "dir/file.parquet", /* generationId= */ 42L),
                /* creationTime= */ 0L,
                /* modificationTime= */ 0L,
                /* size= */ content.length,
                "application/octet-stream",
                /* contentEncoding= */ null,
                /* metadata= */ ImmutableMap.of(),
                /* contentGeneration= */ 42L,
                /* metaGeneration= */ 1L,
                /* verificationAttributes= */ null));
    doReturn(fallbackFileInfo).when(spyMemoryGcsFs).getFileInfoObject(gcsUri);

    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(config);
    fs.setAnalyticsCoreGcsFs(spyAcFs);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(content, /* missing= */ false))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    List<FileStatus> unusableStatuses =
        Arrays.asList(
            new FileStatus(0L, /* isdir= */ true, 1, 64 * 1024 * 1024L, 0L, filePath),
            new FileStatus(-1L, false, 1, 64 * 1024 * 1024L, 0L, filePath),
            new FileStatus(),
            new FileStatus(
                content.length,
                false,
                1,
                64 * 1024 * 1024L,
                0L,
                new Path("gs://test-bucket/other/file.parquet")),
            new FileStatus(
                content.length,
                false,
                1,
                64 * 1024 * 1024L,
                0L,
                new Path("gs://other-bucket/dir/file.parquet")),
            new FileStatus(
                content.length,
                false,
                1,
                64 * 1024 * 1024L,
                0L,
                new Path("viewfs:///dir/file.parquet")),
            new FileStatus(
                content.length, false, 1, 64 * 1024 * 1024L, 0L, new Path("/other/file.parquet")),
            new FileStatus(
                content.length,
                false,
                1,
                64 * 1024 * 1024L,
                0L,
                new Path(URI.create("gs://test-bucket/dir/%2e%2e/file.parquet"))));

    try {
      for (FileStatus unusableStatus : unusableStatuses) {
        clearInvocations(spyMemoryGcsFs, spyAcFs);
        try (FSDataInputStream in =
            fs.openFile(filePath).withFileStatus(unusableStatus).build().get()) {
          assertThat(in.readAllBytes()).isEqualTo(content);
        }
        ArgumentCaptor<GcsFileInfo> captor = ArgumentCaptor.forClass(GcsFileInfo.class);
        verify(spyMemoryGcsFs).getFileInfoObject(gcsUri);
        verify(spyAcFs).open(captor.capture(), any(GcsReadOptions.class));
        assertThat(captor.getValue().getItemInfo().getContentGeneration())
            .isEqualTo(Optional.of(42L));
      }
    } finally {
      fs.close();
    }
  }

  @Test
  public void openFile_withPlainFileStatus_footerCacheEnabled_fallsBackToMetadataLookup()
      throws Exception {
    assertPlainFileStatusCacheFallback("fs.gs.analytics-core.footer.cache.enabled");
  }

  @Test
  public void openFile_withPlainFileStatus_smallObjectCacheEnabled_fallsBackToMetadataLookup()
      throws Exception {
    assertPlainFileStatusCacheFallback("fs.gs.analytics-core.small-file.cache.enabled");
  }

  private void assertPlainFileStatusCacheFallback(String cachePropertyKey) throws Exception {
    byte[] content = "cache-fallback-content".getBytes(UTF_8);
    Configuration config = new Configuration();
    config.setBoolean("fs.gs.analytics.core.enable", true);
    config.setBoolean(cachePropertyKey, true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    fs.initialize(new URI("gs://test-bucket/"), config);
    Path filePath = new Path("gs://test-bucket/dir/cached.parquet");
    URI gcsUri = URI.create("gs://test-bucket/dir/cached.parquet");
    FileInfo fallbackFileInfo =
        FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId("test-bucket", "dir/cached.parquet", /* generationId= */ 77L),
                /* creationTime= */ 0L,
                /* modificationTime= */ 0L,
                /* size= */ content.length,
                "application/octet-stream",
                /* contentEncoding= */ null,
                /* metadata= */ ImmutableMap.of(),
                /* contentGeneration= */ 77L,
                /* metaGeneration= */ 1L,
                /* verificationAttributes= */ null));
    doReturn(fallbackFileInfo).when(spyMemoryGcsFs).getFileInfoObject(gcsUri);

    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(config);
    fs.setAnalyticsCoreGcsFs(spyAcFs);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(content, /* missing= */ false))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    try {
      clearInvocations(spyMemoryGcsFs, spyAcFs);
      FileStatus plainStatus =
          new FileStatus(content.length, false, 1, 64 * 1024 * 1024L, 0L, filePath);
      try (FSDataInputStream in = fs.openFile(filePath).withFileStatus(plainStatus).build().get()) {
        assertThat(in.readAllBytes()).isEqualTo(content);
      }

      ArgumentCaptor<GcsFileInfo> captor = ArgumentCaptor.forClass(GcsFileInfo.class);
      verify(spyMemoryGcsFs).getFileInfoObject(gcsUri);
      verify(spyAcFs).open(captor.capture(), any(GcsReadOptions.class));
      assertThat(captor.getValue().getItemInfo().getContentGeneration())
          .isEqualTo(Optional.of(77L));
    } finally {
      fs.close();
    }
  }

  @Test
  public void openFile_plainFileStatusFallbackEdges_andCacheOptionGuards() throws Exception {
    byte[] content = "edge-fallback-content".getBytes(UTF_8);
    Configuration acConfig = new Configuration();
    acConfig.setBoolean("fs.gs.analytics.core.enable", true);

    GoogleCloudStorageFileSystem spyMemoryGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem acFsInstance = new GoogleHadoopFileSystem(spyMemoryGcsFs);
    acFsInstance.initialize(new URI("gs://test-bucket/"), acConfig);
    Path filePath = new Path("gs://test-bucket/dir/edge.parquet");
    URI gcsUri = URI.create("gs://test-bucket/dir/edge.parquet");
    FileInfo fallbackFileInfo =
        FileInfo.fromItemInfo(
            GoogleCloudStorageItemInfo.createObject(
                new StorageResourceId("test-bucket", "dir/edge.parquet", /* generationId= */ 55L),
                /* creationTime= */ 0L,
                /* modificationTime= */ 0L,
                /* size= */ content.length,
                "application/octet-stream",
                /* contentEncoding= */ null,
                /* metadata= */ ImmutableMap.of(),
                /* contentGeneration= */ 55L,
                /* metaGeneration= */ 1L,
                /* verificationAttributes= */ null));
    doReturn(fallbackFileInfo).when(spyMemoryGcsFs).getFileInfoObject(gcsUri);

    GcsFileSystem spyAcFs = createSpyAnalyticsCoreGcsFs(acConfig);
    doAnswer(invocation -> new InMemoryVectoredReadChannel(content, /* missing= */ false))
        .when(spyAcFs)
        .open(any(GcsFileInfo.class), any(GcsReadOptions.class));

    try {
      FileStatus plainStatus =
          new FileStatus(content.length, false, 1, 64 * 1024 * 1024L, 0L, filePath);

      // Unknown mandatory openFile option throws IAE and closes scope cleanly.
      FutureDataInputStreamBuilder mandatoryBuilder =
          acFsInstance.openFile(filePath).must("unknown.mandatory.key", "val");
      assertThrows(IllegalArgumentException.class, mandatoryBuilder::build);

      // Null FileStatus falls back to metadata lookup.
      acFsInstance.setAnalyticsCoreGcsFs(spyAcFs);
      clearInvocations(spyMemoryGcsFs, spyAcFs);
      try (FSDataInputStream in = acFsInstance.openFile(filePath).build().get()) {
        assertThat(in.readAllBytes()).isEqualTo(content);
      }
      verify(spyMemoryGcsFs).getFileInfoObject(gcsUri);

      // Uninitialized analyticsCoreGcsFs falls back to metadata lookup.
      acFsInstance.setAnalyticsCoreGcsFs(null);
      clearInvocations(spyMemoryGcsFs);
      CompletableFuture<FSDataInputStream> noAcFuture =
          acFsInstance.openFile(filePath).withFileStatus(plainStatus).build();
      assertThrows(ExecutionException.class, noAcFuture::get);
      verify(spyMemoryGcsFs).getFileInfoObject(gcsUri);
    } finally {
      acFsInstance.close();
    }

    // Analytics Core disabled falls back to legacy open even with a plain FileStatus.
    Configuration legacyConfig = new Configuration();
    legacyConfig.setBoolean("fs.gs.analytics.core.enable", false);
    GoogleCloudStorageFileSystem legacySpyGcsFs = createSpyInMemoryGcsFs();
    GoogleHadoopFileSystem legacyFs = new GoogleHadoopFileSystem(legacySpyGcsFs);
    legacyFs.initialize(new URI("gs://test-bucket/"), legacyConfig);
    try {
      FileStatus plainStatus =
          new FileStatus(content.length, false, 1, 64 * 1024 * 1024L, 0L, filePath);
      CompletableFuture<FSDataInputStream> legacyFuture =
          legacyFs.openFile(filePath).withFileStatus(plainStatus).build();
      assertThrows(ExecutionException.class, legacyFuture::get);
      verify(legacySpyGcsFs).getFileInfoObject(gcsUri);
    } finally {
      legacyFs.close();
    }

    // Direct null/empty-options guards on isAnalyticsCoreCacheEnabled.
    assertThat(GoogleHadoopFileSystem.isAnalyticsCoreCacheEnabled(null)).isFalse();
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    when(mockAcFs.getFileSystemOptions()).thenReturn(null);
    assertThat(GoogleHadoopFileSystem.isAnalyticsCoreCacheEnabled(mockAcFs)).isFalse();
    GcsFileSystemOptions mockOptions = mock(GcsFileSystemOptions.class);
    when(mockOptions.getGcsCacheOptions()).thenReturn(null);
    when(mockAcFs.getFileSystemOptions()).thenReturn(mockOptions);
    assertThat(GoogleHadoopFileSystem.isAnalyticsCoreCacheEnabled(mockAcFs)).isFalse();
  }

  private static GoogleCloudStorageFileSystem createSpyInMemoryGcsFs() throws IOException {
    return spy(
        new GoogleCloudStorageFileSystemImpl(
            InMemoryGoogleCloudStorage::new,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(getInMemoryGoogleCloudStorageOptions())
                .build()));
  }

  private static GcsFileSystem createSpyAnalyticsCoreGcsFs(Configuration config) {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.createFromOptions(
            AnalyticsCoreConfigMapper.mapConfigs(config, "fs.gs."), "fs.gs.");
    return spy(
        new GcsFileSystemImpl(
            GoogleCredentials.create(new AccessToken("test-token", null)), options));
  }

  private static final class InMemoryVectoredReadChannel implements VectoredSeekableByteChannel {
    private final byte[] content;
    private final boolean missing;
    private long position = 0L;
    private boolean open = true;

    InMemoryVectoredReadChannel(byte[] content, boolean missing) {
      this.content = content;
      this.missing = missing;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
      if (!open) {
        throw new ClosedChannelException();
      }
      if (missing) {
        throw new FileNotFoundException("Object does not exist");
      }
      if (position >= content.length) {
        return -1;
      }
      int toRead = (int) Math.min(dst.remaining(), content.length - position);
      dst.put(content, (int) position, toRead);
      position += toRead;
      return toRead;
    }

    @Override
    public int write(ByteBuffer src) {
      throw new NonWritableChannelException();
    }

    @Override
    public long position() throws IOException {
      if (!open) {
        throw new ClosedChannelException();
      }
      return position;
    }

    @Override
    public SeekableByteChannel position(long newPosition) throws IOException {
      if (!open) {
        throw new ClosedChannelException();
      }
      this.position = newPosition;
      return this;
    }

    @Override
    public long size() throws IOException {
      if (!open) {
        throw new ClosedChannelException();
      }
      if (missing) {
        throw new FileNotFoundException("Object does not exist");
      }
      return content.length;
    }

    @Override
    public SeekableByteChannel truncate(long size) {
      throw new NonWritableChannelException();
    }

    @Override
    public boolean isOpen() {
      return open;
    }

    @Override
    public void close() {
      open = false;
    }

    @Override
    public void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate) {
      throw new UnsupportedOperationException();
    }
  }
}
