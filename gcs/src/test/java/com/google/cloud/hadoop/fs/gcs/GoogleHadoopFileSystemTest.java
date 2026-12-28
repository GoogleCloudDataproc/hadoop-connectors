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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions.Protocol;
import com.google.cloud.gcs.analyticscore.client.GcsRetryOptions;
import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.hadoop.fs.gcs.auth.AbstractDelegationTokenBinding;
import com.google.cloud.hadoop.fs.gcs.auth.TestDelegationTokenBindingImpl;
import com.google.cloud.hadoop.gcsio.FileInfo;
import com.google.cloud.hadoop.gcsio.ForwardingGoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorage;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions.ClientType;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.ListObjectOptions;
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
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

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
              "Wrong bucket: read-test-bucket, in path: gs://read-test-bucket/bar/test/object,"
                  + " expected bucket: read-test-bucket-other");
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
              "Expected status to be of type GoogleHadoopFileStatus, but found class"
                  + " org.apache.hadoop.fs.FileStatus");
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
  public void hasPathCapability_flatNamespace_checksHnsClosedAndErrors() throws Exception {
    Path standardPath = new Path("gs://" + ghfs.getUri().getAuthority() + "/dir");
    assertThat(ghfs.hasPathCapability(standardPath, "fs.gs.capability.flat.namespace")).isTrue();
    assertThat(ghfs.hasPathCapability(standardPath, "FS.GS.CAPABILITY.FLAT.NAMESPACE")).isTrue();

    try (GoogleHadoopFileSystem hnsFs =
        createInMemoryGoogleHadoopFileSystem(
            gcsOptions ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public boolean isHnBucket(URI src) {
                    return true;
                  }
                })) {
      assertThat(
              hnsFs.hasPathCapability(
                  new Path(hnsFs.getWorkingDirectory(), "dir"), "fs.gs.capability.flat.namespace"))
          .isFalse();
    }

    try (GoogleHadoopFileSystem errFs =
        createInMemoryGoogleHadoopFileSystem(
            gcsOptions ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public boolean isHnBucket(URI src) throws IOException {
                    throw new IOException("layout lookup failed");
                  }
                })) {
      assertThat(
              errFs.hasPathCapability(
                  new Path(errFs.getWorkingDirectory(), "dir"), "fs.gs.capability.flat.namespace"))
          .isFalse();
    }

    GoogleHadoopFileSystem closedFs = createInMemoryGoogleHadoopFileSystem();
    closedFs.close();
    assertThat(
            closedFs.hasPathCapability(
                new Path(closedFs.getWorkingDirectory(), "dir"), "fs.gs.capability.flat.namespace"))
        .isFalse();
  }

  @Test
  public void hasPathCapability_batchMove_checksPreconditionsAndIsHnsAgnostic() throws Exception {
    String bucket = ghfs.getUri().getAuthority();
    Path standardPath = new Path("gs://" + bucket + "/dir");
    assertThat(ghfs.hasPathCapability(standardPath, "fs.gs.capability.batch.move")).isTrue();
    assertThat(ghfs.hasPathCapability(standardPath, "FS.GS.CAPABILITY.BATCH.MOVE")).isTrue();

    // Batch move is HNS-agnostic and returns true without calling isHnBucket.
    try (GoogleHadoopFileSystem hnsAgnosticFs =
        createInMemoryGoogleHadoopFileSystem(
            gcsOptions ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public boolean isHnBucket(URI src) {
                    throw new AssertionError("isHnBucket must not be called");
                  }
                })) {
      assertThat(
              hnsAgnosticFs.hasPathCapability(
                  new Path(hnsAgnosticFs.getWorkingDirectory(), "dir"),
                  "fs.gs.capability.batch.move"))
          .isTrue();
    }

    // Move disabled returns false.
    try (GoogleHadoopFileSystem moveDisabledFs = createMoveDisabledFs()) {
      assertThat(
              moveDisabledFs.hasPathCapability(
                  new Path(moveDisabledFs.getWorkingDirectory(), "dir"),
                  "fs.gs.capability.batch.move"))
          .isFalse();
    }

    // Closed underlying GCSFS (getGcs() == null) returns false.
    try (GoogleHadoopFileSystem closedUnderlyingFs = createInMemoryGoogleHadoopFileSystem()) {
      closedUnderlyingFs.getGcsFs().close();
      assertThat(
              closedUnderlyingFs.hasPathCapability(
                  new Path(closedUnderlyingFs.getWorkingDirectory(), "dir"),
                  "fs.gs.capability.batch.move"))
          .isFalse();
    }

    // Closed FS returns false.
    GoogleHadoopFileSystem closedFs = createInMemoryGoogleHadoopFileSystem();
    closedFs.close();
    assertThat(
            closedFs.hasPathCapability(
                new Path(closedFs.getWorkingDirectory(), "dir"), "fs.gs.capability.batch.move"))
        .isFalse();

    // Downscoped tokens return false directly without throwing.
    Configuration downscopedConf = accessTokenProviderConfig(DownscopedAccessTokenProvider.class);
    try (GoogleHadoopFileSystem downscopedFs = new GoogleHadoopFileSystem()) {
      downscopedFs.initialize(new URI("gs://downscoped-batch-move-bucket/"), downscopedConf);
      assertThat(
              downscopedFs.hasPathCapability(
                  new Path("gs://downscoped-batch-move-bucket/dir"), "fs.gs.capability.batch.move"))
          .isFalse();
    }
  }

  @Test
  public void moveFiles_movesObjectsAndTracksStats() throws Exception {
    GoogleHadoopFileSystem openFs = (GoogleHadoopFileSystem) ghfs;
    Path baseDir = new Path(openFs.getWorkingDirectory(), "move_files_test");
    String specialName = "part:001?a=1#b%20%25 file.parquet";
    Path src1 = new Path(baseDir, "tmp/p=1/part-0.parquet");
    Path src2 = new Path(baseDir, "tmp/" + specialName);
    Path dst1 = new Path(baseDir, "out/p=1/part-0.parquet");
    Path dst2 = new Path(baseDir, "out/" + specialName);
    createFile(src1, new byte[] {1, 2});
    createFile(src2, new byte[] {3, 4, 5});
    createFile(dst2, new byte[] {9});

    Map<Path, Path> moves = new LinkedHashMap<>();
    moves.put(new Path("/move_files_test/tmp/p=1/part-0.parquet"), dst1);
    moves.put(src2, dst2);

    try (LogCapture logs = new LogCapture(GoogleHadoopFileSystem.class)) {
      openFs.moveFiles(moves);
      assertThat(logs.invocationIdOf("moveFiles(size: 2)")).isNotEmpty();
    }
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    assertThat(readBytes(openFs, dst1)).isEqualTo(new byte[] {1, 2});
    assertThat(readBytes(openFs, dst2)).isEqualTo(new byte[] {3, 4, 5});
    assertThat(openFs.exists(src1)).isFalse();
    assertThat(openFs.exists(src2)).isFalse();

    // Empty map succeeds as a no-op.
    openFs.moveFiles(Collections.emptyMap());

    // Partial failure: existing file moves while missing source propagates FileNotFoundException.
    Path partialSrc = new Path(baseDir, "tmp/partial-ok.parquet");
    Path partialDst = new Path(baseDir, "out/partial-ok.parquet");
    createFile(partialSrc, new byte[] {4, 5});
    Map<Path, Path> partialMoves = new LinkedHashMap<>();
    partialMoves.put(partialSrc, partialDst);
    partialMoves.put(new Path(baseDir, "missing.parquet"), new Path(baseDir, "out/missing"));
    assertThrows(FileNotFoundException.class, () -> openFs.moveFiles(partialMoves));
    assertThat(readBytes(openFs, partialDst)).isEqualTo(new byte[] {4, 5});
    assertThat(openFs.exists(partialSrc)).isFalse();
    assertThat(InvocationIdContext.getInvocationId()).isEmpty();

    // Multiple missing sources throw a composite IOException with suppressed FNFE entries.
    Map<Path, Path> multiMissing = new LinkedHashMap<>();
    multiMissing.put(new Path(baseDir, "missing-1"), new Path(baseDir, "out/m1"));
    multiMissing.put(new Path(baseDir, "missing-2"), new Path(baseDir, "out/m2"));
    IOException compositeEx = assertThrows(IOException.class, () -> openFs.moveFiles(multiMissing));
    assertThat(compositeEx).hasMessageThat().contains("Multiple IOExceptions");
    assertThat(compositeEx.getSuppressed()).hasLength(2);

    assertThat(
            openFs
                .getIOStatistics()
                .counters()
                .get(GhfsStatistic.INVOCATION_MOVE_FILES.getSymbol()))
        .isEqualTo(4L);
  }

  @Test
  public void moveFiles_validatesInputsAndPreconditions() throws Exception {
    GoogleHadoopFileSystem openFs = (GoogleHadoopFileSystem) ghfs;
    Path baseDir = new Path(openFs.getWorkingDirectory(), "move_files_validation_test");
    Path dst1 = new Path(baseDir, "out/p=1/part-0.parquet");
    Path existingSrc = new Path(baseDir, "tmp/untouched.parquet");
    createFile(existingSrc, new byte[] {7});

    // Cross-bucket / wrong scheme throws IllegalArgumentException without mutating files.
    Map<Path, Path> wrongBucket =
        Collections.singletonMap(new Path("gs://other-bucket/a"), new Path(baseDir, "out/a"));
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(wrongBucket)))
        .hasMessageThat()
        .contains("Wrong bucket");

    Map<Path, Path> wrongScheme =
        Collections.singletonMap(existingSrc, new Path("file:///tmp/out/a"));
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(wrongScheme)))
        .hasMessageThat()
        .contains("Wrong scheme");
    assertThat(readBytes(openFs, existingSrc)).isEqualTo(new byte[] {7});

    // Self-move, bucket root, duplicate source, duplicate destination, and overlapping src/dst.
    Map<Path, Path> selfMove = Collections.singletonMap(existingSrc, existingSrc);
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(selfMove)))
        .hasMessageThat()
        .contains("Move destination must differ from source");

    Map<Path, Path> rootMove = Collections.singletonMap(new Path("/"), dst1);
    assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(rootMove));

    Map<Path, Path> duplicateSrc = new LinkedHashMap<>();
    duplicateSrc.put(new Path("/dup/a"), new Path(baseDir, "out/1"));
    duplicateSrc.put(
        new Path("gs://" + openFs.getUri().getAuthority() + "/dup/a"), new Path(baseDir, "out/2"));
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(duplicateSrc)))
        .hasMessageThat()
        .contains("Duplicate normalized source path");

    Map<Path, Path> duplicateDst = new LinkedHashMap<>();
    duplicateDst.put(new Path(baseDir, "dup/a"), new Path(baseDir, "out/x"));
    duplicateDst.put(new Path(baseDir, "dup/b"), new Path(baseDir, "out/x"));
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(duplicateDst)))
        .hasMessageThat()
        .contains("Duplicate move destination");

    Map<Path, Path> overlapping = new LinkedHashMap<>();
    overlapping.put(new Path(baseDir, "ov/a"), new Path(baseDir, "ov/b"));
    overlapping.put(new Path(baseDir, "ov/b"), new Path(baseDir, "ov/c"));
    assertThat(assertThrows(IllegalArgumentException.class, () -> openFs.moveFiles(overlapping)))
        .hasMessageThat()
        .contains("overlaps with a source");

    // Null map and null map entries throw NullPointerException.
    assertThrows(NullPointerException.class, () -> openFs.moveFiles(null));
    Map<Path, Path> nullKey = new HashMap<>();
    nullKey.put(null, dst1);
    assertThrows(NullPointerException.class, () -> openFs.moveFiles(nullKey));
    Map<Path, Path> nullVal = new HashMap<>();
    nullVal.put(existingSrc, null);
    assertThrows(NullPointerException.class, () -> openFs.moveFiles(nullVal));

    // Move disabled throws UnsupportedOperationException (including for empty map).
    try (GoogleHadoopFileSystem moveDisabledFs = createMoveDisabledFs()) {
      Map<Path, Path> emptyMap = Collections.emptyMap();
      assertThrows(UnsupportedOperationException.class, () -> moveDisabledFs.moveFiles(emptyMap));
      Map<Path, Path> disabledMove =
          Collections.singletonMap(
              new Path(moveDisabledFs.getWorkingDirectory(), "a"),
              new Path(moveDisabledFs.getWorkingDirectory(), "b"));
      assertThrows(
          UnsupportedOperationException.class, () -> moveDisabledFs.moveFiles(disabledMove));
    }

    try (GoogleHadoopFileSystem closedFs = createInMemoryGoogleHadoopFileSystem()) {
      closedFs.close();
      Map<Path, Path> emptyMap = Collections.emptyMap();
      IOException closedEx = assertThrows(IOException.class, () -> closedFs.moveFiles(emptyMap));
      assertThat(closedEx).hasMessageThat().contains("closed or not initialized");
      assertThat(InvocationIdContext.getInvocationId()).isEmpty();
    }
  }

  private static GoogleHadoopFileSystem createMoveDisabledFs() throws IOException {
    GoogleCloudStorageOptions moveDisabledOpts =
        getInMemoryGoogleCloudStorageOptions().toBuilder().setMoveOperationEnabled(false).build();
    GoogleCloudStorageFileSystem gcsFs =
        new GoogleCloudStorageFileSystemImpl(
            InMemoryGoogleCloudStorage::new,
            GoogleCloudStorageFileSystemOptions.builder()
                .setCloudStorageOptions(moveDisabledOpts)
                .build());
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(gcsFs);
    fs.initialize(URI.create("gs://move-disabled-bucket"), new Configuration());
    return fs;
  }

  private static byte[] readBytes(FileSystem fs, Path path) throws IOException {
    try (FSDataInputStream in = fs.open(path)) {
      return in.readAllBytes();
    }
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

  @Test
  public void createAndMkdirs_stagingConflictCheckSkipFlag_honoredEndToEnd() throws Exception {
    String bucket = "ghfs-staging-skip-bucket";

    // Default (flag unset / false): staging conflict checks remain active.
    Configuration defaultConf = new Configuration();
    GoogleCloudStorageFileSystem defaultGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            opts ->
                seedStagingConflictBucket(opts, bucket, new AtomicInteger(), new AtomicInteger()),
            GoogleHadoopFileSystemConfiguration.getGcsFsOptionsBuilder(defaultConf).build());
    try (GoogleHadoopFileSystem defaultGhfs = new GoogleHadoopFileSystem(defaultGcsFs)) {
      defaultGhfs.initialize(new URI("gs://" + bucket), defaultConf);
      assertThrows(
          FileAlreadyExistsException.class,
          () ->
              defaultGhfs.create(new Path("gs://" + bucket + "/tbl/_temporary/0/part-0")).close());
      assertThrows(
          FileAlreadyExistsException.class,
          () -> defaultGhfs.mkdirs(new Path("gs://" + bucket + "/tbl/_temporary/sub")));
    }

    // Opt-in enabled (true): isolated counters for create, hsync tail files, overwrite, and mkdirs.
    AtomicInteger skipGetItemInfosCalls = new AtomicInteger();
    AtomicInteger skipListObjectInfoCalls = new AtomicInteger();
    Configuration skipConf = new Configuration();
    skipConf.setBoolean(
        GoogleHadoopFileSystemConfiguration.GCS_CREATE_ITEMS_CONFLICT_CHECK_STAGING_SKIP_ENABLE
            .getKey(),
        true);
    GoogleCloudStorageFileSystem skipGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            opts ->
                seedStagingConflictBucket(
                    opts, bucket, skipGetItemInfosCalls, skipListObjectInfoCalls),
            GoogleHadoopFileSystemConfiguration.getGcsFsOptionsBuilder(skipConf).build());
    try (GoogleHadoopFileSystem skipGhfs = new GoogleHadoopFileSystem(skipGcsFs)) {
      skipGhfs.initialize(new URI("gs://" + bucket), skipConf);
      for (String stagingPath :
          new String[] {
            "/tbl/_temporary/0/part-0",
            "/tbl/.spark-staging-1/part-0",
            "/tbl/.hive-staging_1/part-0",
            "/tbl/.staging/part-0"
          }) {
        skipGetItemInfosCalls.set(0);
        skipListObjectInfoCalls.set(0);
        Path target = new Path("gs://" + bucket + stagingPath);
        try (FSDataOutputStream out = skipGhfs.create(target, /* overwrite= */ false)) {
          out.write("part1-".getBytes(UTF_8));
          out.hsync();
          out.write("part2".getBytes(UTF_8));
        }
        assertThat(skipGetItemInfosCalls.get()).isEqualTo(0);
        assertThat(skipListObjectInfoCalls.get()).isEqualTo(0);
        try (FSDataInputStream in = skipGhfs.open(target)) {
          assertThat(new String(in.readAllBytes(), UTF_8)).isEqualTo("part1-part2");
        }
      }

      // overwrite=true on existing staging file skips conflict checks and replaces content.
      skipGetItemInfosCalls.set(0);
      skipListObjectInfoCalls.set(0);
      Path overwriteTarget = new Path("gs://" + bucket + "/tbl/_temporary/0/part-0");
      try (FSDataOutputStream out = skipGhfs.create(overwriteTarget, /* overwrite= */ true)) {
        out.write("overwritten".getBytes(UTF_8));
      }
      assertThat(skipGetItemInfosCalls.get()).isEqualTo(0);
      assertThat(skipListObjectInfoCalls.get()).isEqualTo(0);
      try (FSDataInputStream in = skipGhfs.open(overwriteTarget)) {
        assertThat(new String(in.readAllBytes(), UTF_8)).isEqualTo("overwritten");
      }

      for (String successPath : new String[] {"/tbl/_SUCCESS", "/_SUCCESS"}) {
        skipGetItemInfosCalls.set(0);
        skipListObjectInfoCalls.set(0);
        Path target = new Path("gs://" + bucket + successPath);
        skipGhfs.create(target, /* overwrite= */ false).close();
        assertThat(skipGetItemInfosCalls.get()).isEqualTo(0);
        assertThat(skipListObjectInfoCalls.get()).isEqualTo(0);
        assertThat(skipGhfs.exists(target)).isTrue();
      }

      for (String stagingDir : new String[] {"/tbl/_temporary", "/tbl/_temporary/sub"}) {
        skipGetItemInfosCalls.set(0);
        skipListObjectInfoCalls.set(0);
        assertThat(skipGhfs.mkdirs(new Path("gs://" + bucket + stagingDir))).isTrue();
        assertThat(skipGetItemInfosCalls.get()).isEqualTo(0);
        assertThat(skipListObjectInfoCalls.get()).isEqualTo(0);
      }

      // Non-staging protected paths under clean parents still enforce ancestor and dir conflicts.
      FileAlreadyExistsException ancestorErr =
          assertThrows(
              FileAlreadyExistsException.class,
              () ->
                  skipGhfs.create(new Path("gs://" + bucket + "/delta/_delta_log/0.json")).close());
      assertThat(ancestorErr).hasCauseThat().hasMessageThat().contains("delta/_delta_log");

      FileAlreadyExistsException sameNameDirErr =
          assertThrows(
              FileAlreadyExistsException.class,
              () -> skipGhfs.create(new Path("gs://" + bucket + "/clean/_temporary")).close());
      assertThat(sameNameDirErr)
          .hasCauseThat()
          .hasMessageThat()
          .contains("A directory with that name exists");
    }
  }

  private static GoogleCloudStorage seedStagingConflictBucket(
      GoogleCloudStorageOptions opts,
      String bucket,
      AtomicInteger getItemInfosCalls,
      AtomicInteger listObjectInfoCalls)
      throws IOException {
    GoogleCloudStorage countingGcs =
        new ForwardingGoogleCloudStorage(new InMemoryGoogleCloudStorage(opts)) {
          @Override
          public List<GoogleCloudStorageItemInfo> getItemInfos(List<StorageResourceId> resourceIds)
              throws IOException {
            getItemInfosCalls.incrementAndGet();
            return super.getItemInfos(resourceIds);
          }

          @Override
          public List<GoogleCloudStorageItemInfo> listObjectInfo(
              String bucketName, String objectNamePrefix, ListObjectOptions listOptions)
              throws IOException {
            listObjectInfoCalls.incrementAndGet();
            return super.listObjectInfo(bucketName, objectNamePrefix, listOptions);
          }
        };
    countingGcs.createBucket(bucket);
    for (String obj :
        new String[] {
          "tbl",
          "tbl/_temporary/0/part-0/",
          "tbl/.spark-staging-1/part-0/",
          "tbl/.hive-staging_1/part-0/",
          "tbl/.staging/part-0/",
          "tbl/_SUCCESS/",
          "delta/_delta_log",
          "clean/_temporary/",
        }) {
      countingGcs.createEmptyObject(new StorageResourceId(bucket, obj));
    }
    return countingGcs;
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
}
