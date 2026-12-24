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
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystem;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsRenameOptions;
import com.google.cloud.gcs.analyticscore.client.GcsWriteOptions;
import com.google.cloud.gcs.analyticscore.client.VerificationAttributes;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GcsFileChecksumType;
import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem.GlobAlgorithm;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystem;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemImpl;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemOptions;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageItemInfo;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageReadOptions;
import com.google.cloud.hadoop.gcsio.testing.InMemoryGoogleCloudStorage;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.util.EnumSet;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

/** Unit tests for routing GHFS directory and metadata operations through GCS Analytics Core. */
@RunWith(JUnit4.class)
public class GoogleHadoopFileSystemAnalyticsCoreDirectoryOpsTest {

  private static final String BUCKET = "test-dir-ops-bucket";
  private static final URI BUCKET_URI = URI.create("gs://" + BUCKET + "/");

  private static GoogleCloudStorageFileSystem newInMemoryGcsFs(
      GoogleCloudStorageFileSystemOptions options) throws IOException {
    return new GoogleCloudStorageFileSystemImpl(
        InMemoryGoogleCloudStorage::new,
        options.toBuilder()
            .setCloudStorageOptions(
                InMemoryGoogleCloudStorage.getInMemoryGoogleCloudStorageOptions())
            .build());
  }

  private static Configuration dirOpsConfig() {
    Configuration config = new Configuration(/* loadDefaults= */ false);
    config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    return config;
  }

  private static GcsFileInfo objectFileInfo(
      String objectName,
      long size,
      long generation,
      String contentEncoding,
      VerificationAttributes verificationAttributes) {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(objectName).build();
    GcsItemInfo.Builder itemBuilder =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setItemType(GcsItemInfo.ItemType.OBJECT)
            .setSize(size)
            .setCreationTime(1_000L)
            .setModificationTime(2_000L)
            .setContentType("application/octet-stream")
            .setContentGeneration(generation)
            .setMetaGeneration(5L);
    if (contentEncoding != null) {
      itemBuilder.setContentEncoding(contentEncoding);
    }
    if (verificationAttributes != null) {
      itemBuilder.setVerificationAttributes(verificationAttributes);
    }
    return GcsFileInfo.builder()
        .setItemInfo(itemBuilder.build())
        .setUri(URI.create("gs://" + BUCKET + "/" + objectName))
        .setAttributes(ImmutableMap.of())
        .build();
  }

  private static GcsFileInfo nativeFolderFileInfo(String folderName) {
    String dirName = folderName.endsWith("/") ? folderName : folderName + "/";
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(dirName).build();
    return GcsFileInfo.builder()
        .setItemInfo(GcsItemInfo.createFolder(itemId, 10_000L, 20_000L, 4L))
        .setUri(URI.create("gs://" + BUCKET + "/" + dirName))
        .setAttributes(ImmutableMap.of())
        .build();
  }

  private static GcsFileInfo inferredDirFileInfo(String dirName) {
    String normalized = dirName.endsWith("/") ? dirName : dirName + "/";
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(normalized).build();
    return GcsFileInfo.builder()
        .setItemInfo(GcsItemInfo.createInferredDirectory(itemId))
        .setUri(URI.create("gs://" + BUCKET + "/" + normalized))
        .setAttributes(ImmutableMap.of())
        .build();
  }

  @Test
  public void initialize_directoryOpsAndPerformanceCacheEnabled_throwsIllegalArgumentException() {
    Configuration config = new Configuration();
    config.setEnum("fs.gs.auth.type", AuthenticationType.UNAUTHENTICATED);
    config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
    config.setBoolean("fs.gs.performance.cache.enable", true);
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> fs.initialize(BUCKET_URI, config));

    assertThat(thrown)
        .hasMessageThat()
        .contains("fs.gs.analytics.core.directory.operations.enable");
    assertThat(thrown).hasMessageThat().contains("fs.gs.performance.cache.enable");
  }

  @Test
  public void initialize_directoryOpsEnabled_forcesDefaultGlobAlgorithmAndMapsOptions()
      throws Exception {
    for (GlobAlgorithm configured :
        new GlobAlgorithm[] {GlobAlgorithm.CONCURRENT, GlobAlgorithm.FLAT}) {
      Configuration config = new Configuration();
      config.setEnum("fs.gs.auth.type", AuthenticationType.UNAUTHENTICATED);
      config.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
      config.setEnum("fs.gs.glob.algorithm", configured);
      config.setBoolean("fs.gs.bucket.delete.enable", true);
      config.setBoolean("fs.gs.hierarchical.namespace.folders.enable", false);
      config.set("fs.gs.marker.file.pattern", "_SUCCESS");

      try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem()) {
        fs.initialize(BUCKET_URI, config);

        assertThat(fs.globAlgorithm).isEqualTo(GlobAlgorithm.DEFAULT);
        assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isTrue();
        assertThat(fs.useAnalyticsCoreDirectoryOps()).isTrue();
        assertThat(fs.getAnalyticsCoreGcsFs()).isNotNull();

        GcsFileSystemOptions acOptions = fs.getAnalyticsCoreGcsFs().getFileSystemOptions();
        assertThat(acOptions.isBucketDeleteEnabled()).isTrue();
        assertThat(acOptions.isHnsApiEnabled()).isFalse();
        assertThat(acOptions.isHnsRecursiveDeleteEnabled()).isTrue();
        assertThat(acOptions.getMarkerFilePattern().isPresent()).isTrue();
      }
    }
  }

  @Test
  public void singleArgTestConstructor_keepsAnalyticsCoreDirectoryOpsDisabledWhenNotInjected()
      throws Exception {
    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isTrue();
      assertThat(fs.useAnalyticsCoreDirectoryOps()).isFalse();
    }
  }

  @Test
  public void initialize_cachesDirectoryOpsFlagAgainstSubsequentConfigurationMutation()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    Configuration disabledConfig = new Configuration(/* loadDefaults= */ false);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, disabledConfig);
      assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isFalse();
      assertThat(fs.useAnalyticsCoreDirectoryOps()).isFalse();

      // Mutating the shared Configuration after initialize() must not toggle routing on.
      disabledConfig.setBoolean("fs.gs.analytics.core.directory.operations.enable", true);
      assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isFalse();
      assertThat(fs.useAnalyticsCoreDirectoryOps()).isFalse();
    }

    Configuration enabledConfig = dirOpsConfig();
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, enabledConfig);
      assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isTrue();
      assertThat(fs.useAnalyticsCoreDirectoryOps()).isTrue();

      // Mutating the shared Configuration after initialize() must not toggle routing off.
      enabledConfig.setBoolean("fs.gs.analytics.core.directory.operations.enable", false);
      assertThat(fs.isAnalyticsCoreDirectoryOperationsEnabled()).isTrue();
      assertThat(fs.useAnalyticsCoreDirectoryOps()).isTrue();
    }
  }

  @Test
  public void getFileStatus_routesThroughAnalyticsCoreAndPreservesMetadata() throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI fileUri = URI.create("gs://" + BUCKET + "/a/b.txt");
    URI folderUri = URI.create("gs://" + BUCKET + "/hnsdir");
    URI missingUri = URI.create("gs://" + BUCKET + "/missing.txt");

    when(mockAcFs.getFileInfo(fileUri))
        .thenReturn(objectFileInfo("a/b.txt", 512L, 777L, "gzip", null));
    when(mockAcFs.getFileInfo(folderUri)).thenReturn(nativeFolderFileInfo("hnsdir"));
    when(mockAcFs.getFileInfo(missingUri)).thenThrow(new FileNotFoundException("not found"));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      FileStatus fileStatus = fs.getFileStatus(new Path(fileUri));
      assertThat(fileStatus.isFile()).isTrue();
      assertThat(fileStatus.getLen()).isEqualTo(512L);
      assertThat(fileStatus.getModificationTime()).isEqualTo(2_000L);
      assertThat(((GoogleHadoopFileStatus) fileStatus).getFileInfo().getGenerationId())
          .isEqualTo(777L);

      FileStatus dirStatus = fs.getFileStatus(new Path(folderUri));
      assertThat(dirStatus.isDirectory()).isTrue();
      assertThat(dirStatus.getModificationTime()).isEqualTo(20_000L);
      assertThat(dirStatus.getPath()).isEqualTo(new Path("gs://" + BUCKET + "/hnsdir"));

      FileNotFoundException missing =
          assertThrows(FileNotFoundException.class, () -> fs.getFileStatus(new Path(missingUri)));
      assertThat(missing).hasMessageThat().contains("File not found:");
      assertThat(missing).hasCauseThat().isInstanceOf(FileNotFoundException.class);
    }
  }

  @Test
  public void getFileStatus_rejectsRemoteDotSegmentObjectName() throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI queryUri = URI.create("gs://" + BUCKET + "/legit");
    GcsItemId maliciousId =
        GcsItemId.builder().setBucketName(BUCKET).setObjectName("a/../b").build();
    GcsFileInfo malicious =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(maliciousId)
                    .setItemType(GcsItemInfo.ItemType.OBJECT)
                    .setSize(10L)
                    .build())
            .setUri(URI.create("gs://" + BUCKET + "/a/../b"))
            .setAttributes(ImmutableMap.of())
            .build();
    when(mockAcFs.getFileInfo(queryUri)).thenReturn(malicious);

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      IOException thrown =
          assertThrows(IOException.class, () -> fs.getFileStatus(new Path(queryUri)));
      assertThat(thrown).hasMessageThat().contains("'.' or '..'");
    }
  }

  @Test
  public void getFileStatusWithHint_fileHintUsesGetFileInfoObjectAndFallsBackToDirectoryUri()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI fileUri = URI.create("gs://" + BUCKET + "/file.parquet");
    URI dirAsFileUri = URI.create("gs://" + BUCKET + "/dir");
    URI dirUri = URI.create("gs://" + BUCKET + "/dir/");
    URI bucketUri = URI.create("gs://" + BUCKET + "/");

    when(mockAcFs.getFileInfoObject(fileUri))
        .thenReturn(objectFileInfo("file.parquet", 100L, 12L, null, null));
    when(mockAcFs.getFileInfoObject(dirAsFileUri)).thenThrow(new FileNotFoundException("no obj"));
    when(mockAcFs.getFileInfo(dirUri)).thenReturn(nativeFolderFileInfo("dir"));
    when(mockAcFs.getFileInfo(bucketUri))
        .thenReturn(
            GcsFileInfo.builder()
                .setItemInfo(
                    GcsItemInfo.createBucket(GcsItemId.builder().setBucketName(BUCKET).build()))
                .setUri(bucketUri)
                .setAttributes(ImmutableMap.of())
                .build());

    Configuration fileHint = new Configuration(/* loadDefaults= */ false);
    fileHint.set(GoogleHadoopFileSystem.GETFILESTATUS_FILETYPE_HINT, "file");

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      FileStatus fileStatus = fs.getFileStatusWithHint(new Path(fileUri), fileHint);
      assertThat(fileStatus.isFile()).isTrue();
      verify(mockAcFs).getFileInfoObject(fileUri);
      verify(mockAcFs, never()).getFileInfo(fileUri);

      FileStatus dirStatus = fs.getFileStatusWithHint(new Path(dirAsFileUri), fileHint);
      assertThat(dirStatus.isDirectory()).isTrue();
      verify(mockAcFs).getFileInfoObject(dirAsFileUri);
      verify(mockAcFs).getFileInfo(dirUri);
      verify(mockAcFs, never()).getFileInfo(dirAsFileUri);

      // Bucket root must skip getFileInfoObject and call getFileInfo directly.
      FileStatus rootStatus = fs.getFileStatusWithHint(new Path(bucketUri), fileHint);
      assertThat(rootStatus.isDirectory()).isTrue();
      verify(mockAcFs, never()).getFileInfoObject(bucketUri);
      verify(mockAcFs).getFileInfo(bucketUri);
    }
  }

  @Test
  public void listStatus_routesThroughAnalyticsCoreForObjectsNativeFoldersAndInferredDirs()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI dirUri = URI.create("gs://" + BUCKET + "/parent");
    URI missingUri = URI.create("gs://" + BUCKET + "/missing");

    when(mockAcFs.listFileInfo(dirUri))
        .thenReturn(
            ImmutableList.of(
                objectFileInfo("parent/f1.txt", 42L, 5L, null, null),
                nativeFolderFileInfo("parent/native"),
                inferredDirFileInfo("parent/inferred")));
    when(mockAcFs.listFileInfo(missingUri)).thenThrow(new FileNotFoundException("missing"));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      FileStatus[] statuses = fs.listStatus(new Path(dirUri));
      assertThat(statuses).hasLength(3);
      assertThat(statuses[0].getPath()).isEqualTo(new Path("gs://" + BUCKET + "/parent/f1.txt"));
      assertThat(statuses[0].isFile()).isTrue();
      assertThat(statuses[1].getPath()).isEqualTo(new Path("gs://" + BUCKET + "/parent/native"));
      assertThat(statuses[1].isDirectory()).isTrue();
      assertThat(statuses[1].getModificationTime()).isEqualTo(20_000L);
      assertThat(statuses[2].getPath()).isEqualTo(new Path("gs://" + BUCKET + "/parent/inferred"));
      assertThat(statuses[2].isDirectory()).isTrue();
      assertThat(statuses[2].getModificationTime()).isEqualTo(0L);

      assertThrows(FileNotFoundException.class, () -> fs.listStatus(new Path(missingUri)));
    }
  }

  @Test
  public void mkdirs_routesThroughAnalyticsCoreAndTranslatesFileAlreadyExists() throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI okUri = URI.create("gs://" + BUCKET + "/newdir");
    URI conflictUri = URI.create("gs://" + BUCKET + "/conflict");
    doThrow(new java.nio.file.FileAlreadyExistsException("file exists"))
        .when(mockAcFs)
        .mkdirs(conflictUri);

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      assertThat(fs.mkdirs(new Path(okUri))).isTrue();
      verify(mockAcFs).mkdirs(okUri);

      assertThrows(FileAlreadyExistsException.class, () -> fs.mkdirs(new Path(conflictUri)));
    }
  }

  @Test
  public void delete_routesThroughAnalyticsCoreAndClassifiesErrorsFailClosed() throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI okUri = URI.create("gs://" + BUCKET + "/ok");
    URI missingUri = URI.create("gs://" + BUCKET + "/missing");
    URI nonEmptyUri = URI.create("gs://" + BUCKET + "/nonempty");
    URI deniedUri = URI.create("gs://" + BUCKET + "/denied");
    URI suppressedDeniedUri = URI.create("gs://" + BUCKET + "/suppressed");

    doThrow(new FileNotFoundException("missing")).when(mockAcFs).delete(missingUri, false);
    doThrow(new DirectoryNotEmptyException("non-empty")).when(mockAcFs).delete(nonEmptyUri, false);
    doThrow(new AccessDeniedException("denied")).when(mockAcFs).delete(deniedUri, true);
    FileNotFoundException suppressedDenied = new FileNotFoundException("missing");
    suppressedDenied.addSuppressed(new AccessDeniedException("denied probe"));
    doThrow(suppressedDenied).when(mockAcFs).delete(suppressedDeniedUri, true);

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      assertThat(fs.delete(new Path(okUri), true)).isTrue();
      verify(mockAcFs).delete(okUri, true);

      assertThat(fs.delete(new Path(missingUri), false)).isFalse();
      assertThrows(DirectoryNotEmptyException.class, () -> fs.delete(new Path(nonEmptyUri), false));
      assertThrows(AccessDeniedException.class, () -> fs.delete(new Path(deniedUri), true));
      assertThrows(
          FileNotFoundException.class, () -> fs.delete(new Path(suppressedDeniedUri), true));
    }
  }

  @Test
  public void rename_routesThroughAnalyticsCoreWithHadoopOptionsAndClassifiesErrors()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI srcUri = URI.create("gs://" + BUCKET + "/src");
    URI dstUri = URI.create("gs://" + BUCKET + "/dst");
    URI traversalSrc = URI.create("gs://" + BUCKET + "/staging");
    URI deniedSrc = URI.create("gs://" + BUCKET + "/denied");
    URI suppressedSrc = URI.create("gs://" + BUCKET + "/suppressed");

    doThrow(new IOException("Refusing to rename 'gs://" + BUCKET + "/staging/../victim/x'"))
        .when(mockAcFs)
        .rename(eq(traversalSrc), eq(dstUri), any(GcsRenameOptions.class));
    doThrow(new AccessDeniedException("denied"))
        .when(mockAcFs)
        .rename(eq(deniedSrc), eq(dstUri), any(GcsRenameOptions.class));
    FileNotFoundException suppressedDenied = new FileNotFoundException("src missing");
    suppressedDenied.addSuppressed(new AccessDeniedException("dst probe denied"));
    doThrow(suppressedDenied)
        .when(mockAcFs)
        .rename(eq(suppressedSrc), eq(dstUri), any(GcsRenameOptions.class));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      assertThat(fs.rename(new Path(srcUri), new Path(dstUri))).isTrue();
      ArgumentCaptor<GcsRenameOptions> optionsCaptor =
          ArgumentCaptor.forClass(GcsRenameOptions.class);
      verify(mockAcFs).rename(eq(srcUri), eq(dstUri), optionsCaptor.capture());
      assertThat(optionsCaptor.getValue().isMoveIntoExistingDirectory()).isTrue();

      assertThat(fs.rename(new Path(BUCKET_URI), new Path(dstUri))).isFalse();
      assertThat(fs.rename(new Path(traversalSrc), new Path(dstUri))).isFalse();
      assertThrows(
          AccessDeniedException.class, () -> fs.rename(new Path(deniedSrc), new Path(dstUri)));
      assertThrows(
          FileNotFoundException.class, () -> fs.rename(new Path(suppressedSrc), new Path(dstUri)));
    }
  }

  @Test
  public void createNonRecursive_checksOpenAndRoutesParentLookupToAnalyticsCore() throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI existingParent = URI.create("gs://" + BUCKET + "/existing/");
    URI missingParent = URI.create("gs://" + BUCKET + "/missing/");
    URI fileUnderExistingDir = URI.create("gs://" + BUCKET + "/existing/file.txt/");

    when(mockAcFs.getFileInfo(existingParent)).thenReturn(nativeFolderFileInfo("existing"));
    when(mockAcFs.getFileInfo(missingParent)).thenThrow(new FileNotFoundException("missing"));
    when(mockAcFs.getFileInfo(fileUnderExistingDir))
        .thenThrow(new FileNotFoundException("no conflicting dir"));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    memoryGcsFs.mkdir(BUCKET_URI);

    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs);
    fs.initialize(BUCKET_URI, dirOpsConfig());

    FileNotFoundException missing =
        assertThrows(
            FileNotFoundException.class,
            () ->
                fs.createNonRecursive(
                    new Path("gs://" + BUCKET + "/missing/file.txt"),
                    FsPermission.getFileDefault(),
                    EnumSet.of(CreateFlag.CREATE),
                    1024,
                    (short) 1,
                    1024,
                    null));
    assertThat(missing).hasMessageThat().contains("parent folder does not exist");

    try (FSDataOutputStream out =
        fs.createNonRecursive(
            new Path("gs://" + BUCKET + "/existing/file.txt"),
            FsPermission.getFileDefault(),
            EnumSet.of(CreateFlag.CREATE),
            1024,
            (short) 1,
            1024,
            null)) {
      out.write(42);
    }
    verify(mockAcFs).getFileInfo(existingParent);

    fs.close();
    IOException closed =
        assertThrows(
            IOException.class,
            () ->
                fs.createNonRecursive(
                    new Path("gs://" + BUCKET + "/existing/after_close.txt"),
                    FsPermission.getFileDefault(),
                    EnumSet.of(CreateFlag.CREATE),
                    1024,
                    (short) 1,
                    1024,
                    null));
    assertThat(closed).hasMessageThat().contains("closed");
  }

  @Test
  public void getFileChecksum_routesThroughAnalyticsCoreForMd5AndCrc32c() throws Exception {
    byte[] md5 = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    byte[] crc32c = new byte[] {21, 22, 23, 24};
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI fileUri = URI.create("gs://" + BUCKET + "/checksum.bin");
    when(mockAcFs.getFileInfo(fileUri))
        .thenReturn(
            objectFileInfo(
                "checksum.bin", 64L, 10L, null, VerificationAttributes.create(md5, crc32c)));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    Configuration md5Config = dirOpsConfig();
    md5Config.setEnum("fs.gs.checksum.type", GcsFileChecksumType.MD5);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, md5Config);
      FileChecksum checksum = fs.getFileChecksum(new Path(fileUri));
      assertThat(checksum.getAlgorithmName()).isEqualTo("MD5");
      assertThat(checksum.getBytes()).isEqualTo(md5);
    }

    GoogleCloudStorageFileSystem memoryGcsFs2 =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    Configuration crcConfig = dirOpsConfig();
    crcConfig.setEnum("fs.gs.checksum.type", GcsFileChecksumType.CRC32C);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs2, mockAcFs)) {
      fs.initialize(BUCKET_URI, crcConfig);
      FileChecksum checksum = fs.getFileChecksum(new Path(fileUri));
      assertThat(checksum.getAlgorithmName()).isEqualTo("COMPOSITE-CRC32C");
      assertThat(checksum.getBytes()).isEqualTo(crc32c);
    }
  }

  @Test
  public void legacyCreate_withDirectoryOpsEnabled_rejectsEmptyNativeHnsFolderAndHonorsStagingSkip()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI emptyFolderDirUri = URI.create("gs://" + BUCKET + "/empty_hns_folder/");
    when(mockAcFs.getFileInfo(emptyFolderDirUri))
        .thenReturn(nativeFolderFileInfo("empty_hns_folder"));

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(
            GoogleCloudStorageFileSystemOptions.builder()
                .setEnsureNoConflictingItems(true)
                .setSkipConflictCheckForStagingPathsEnabled(true)
                .build());
    memoryGcsFs.mkdir(BUCKET_URI);

    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());

      // Even with overwrite=true, creating a file at an empty HNS folder path must fail.
      assertThrows(
          FileAlreadyExistsException.class,
          () -> fs.create(new Path("gs://" + BUCKET + "/empty_hns_folder"), /* overwrite= */ true));

      // Staging paths skip the directory conflict check when staging-skip is enabled.
      Path stagingFile = new Path("gs://" + BUCKET + "/_temporary/0/part-00000");
      try (FSDataOutputStream out = fs.create(stagingFile)) {
        out.write(1);
      }
      verify(mockAcFs, never())
          .getFileInfo(URI.create("gs://" + BUCKET + "/_temporary/0/part-00000/"));
    }
  }

  @Test
  public void create_withAnalyticsWriteAndDirectoryOpsEnabled_overwriteTrue_rejectsDirectories()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    when(mockAcFs.getFileSystemOptions())
        .thenReturn(
            GcsFileSystemOptions.builder()
                .setGcsClientOptions(
                    GcsClientOptions.builder()
                        .setGcsWriteOptions(GcsWriteOptions.builder().build())
                        .build())
                .build());

    GcsItemId nativeFolderId =
        GcsItemId.builder().setBucketName(BUCKET).setObjectName("hns_folder").build();
    GcsItemId placeholderDirId =
        GcsItemId.builder().setBucketName(BUCKET).setObjectName("placeholder_dir").build();
    GcsItemId inferredDirId =
        GcsItemId.builder().setBucketName(BUCKET).setObjectName("inferred_dir").build();

    when(mockAcFs.getFileInfo(nativeFolderId)).thenReturn(nativeFolderFileInfo("hns_folder"));
    when(mockAcFs.getFileInfo(placeholderDirId))
        .thenReturn(
            GcsFileInfo.builder()
                .setItemInfo(
                    GcsItemInfo.createPlaceholderDirectory(
                        GcsItemId.builder()
                            .setBucketName(BUCKET)
                            .setObjectName("placeholder_dir/")
                            .build()))
                .setUri(URI.create("gs://" + BUCKET + "/placeholder_dir/"))
                .setAttributes(ImmutableMap.of())
                .build());
    when(mockAcFs.getFileInfo(inferredDirId)).thenReturn(inferredDirFileInfo("inferred_dir"));

    Configuration bothEnabled = dirOpsConfig();
    bothEnabled.setBoolean("fs.gs.analytics.core.write.enable", true);

    GoogleCloudStorageFileSystem memoryGcsFs =
        newInMemoryGcsFs(GoogleCloudStorageFileSystemOptions.DEFAULT);
    memoryGcsFs.mkdir(BUCKET_URI);

    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, bothEnabled);

      for (String name : new String[] {"hns_folder", "placeholder_dir", "inferred_dir"}) {
        FileAlreadyExistsException thrown =
            assertThrows(
                FileAlreadyExistsException.class,
                () -> fs.create(new Path("gs://" + BUCKET + "/" + name), /* overwrite= */ true));
        assertThat(thrown).hasMessageThat().contains("A directory with that name exists");
      }
      verify(mockAcFs, never()).create(any(GcsItemId.class), any(GcsWriteOptions.class));
    }
  }

  @Test
  public void openWithStatus_fromAnalyticsCoreGetFileStatus_preservesGzipEncodingAndGeneration()
      throws Exception {
    GcsFileSystem mockAcFs = mock(GcsFileSystem.class);
    URI gzipUri = URI.create("gs://" + BUCKET + "/data.gz");
    when(mockAcFs.getFileInfo(gzipUri))
        .thenReturn(objectFileInfo("data.gz", 16L, 55L, "gzip", null));

    AtomicReference<GoogleCloudStorageItemInfo> openedItemInfo = new AtomicReference<>();
    GoogleCloudStorageFileSystemOptions options =
        GoogleCloudStorageFileSystemOptions.DEFAULT.toBuilder()
            .setCloudStorageOptions(
                InMemoryGoogleCloudStorage.getInMemoryGoogleCloudStorageOptions())
            .build();
    GoogleCloudStorageFileSystem memoryGcsFs =
        new GoogleCloudStorageFileSystemImpl(
            gcsOptions ->
                new InMemoryGoogleCloudStorage(gcsOptions) {
                  @Override
                  public SeekableByteChannel open(
                      GoogleCloudStorageItemInfo itemInfo,
                      GoogleCloudStorageReadOptions readOptions)
                      throws IOException {
                    openedItemInfo.set(itemInfo);
                    if (!readOptions.isGzipEncodingSupportEnabled()
                        && "gzip".equalsIgnoreCase(itemInfo.getContentEncoding())) {
                      throw new IOException(
                          "Cannot read GZIP encoded files - content encoding support is disabled.");
                    }
                    return super.open(itemInfo, readOptions);
                  }
                },
            options);
    memoryGcsFs.mkdir(BUCKET_URI);
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem(memoryGcsFs, mockAcFs)) {
      fs.initialize(BUCKET_URI, dirOpsConfig());
      FileStatus status = fs.getFileStatus(new Path(gzipUri));

      IOException thrown = assertThrows(IOException.class, () -> fs.open(status));
      assertThat(thrown).hasMessageThat().contains("GZIP");
      assertThat(openedItemInfo.get()).isNotNull();
      assertThat(openedItemInfo.get().getContentEncoding()).isEqualTo("gzip");
      assertThat(openedItemInfo.get().getContentType()).isEqualTo("application/octet-stream");
      assertThat(openedItemInfo.get().getMetaGeneration()).isEqualTo(5L);
      assertThat(openedItemInfo.get().getContentGeneration()).isEqualTo(55L);
      assertThat(openedItemInfo.get().getResourceId().getGenerationId()).isEqualTo(55L);
    }
  }
}
