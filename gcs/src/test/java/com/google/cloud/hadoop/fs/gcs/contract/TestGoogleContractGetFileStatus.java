/*
 * Copyright 2020 Google LLC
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

package com.google.cloud.hadoop.fs.gcs.contract;

import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem;
import com.google.cloud.hadoop.gcsio.integration.GoogleCloudStorageTestHelper.TestBucketHelper;
import java.io.FileNotFoundException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractGetFileStatusTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class TestGoogleContractGetFileStatus extends AbstractContractGetFileStatusTest {

  private static final TestBucketHelper TEST_BUCKET_HELPER =
      new TestBucketHelper(GoogleContract.TEST_BUCKET_NAME_PREFIX);

  private static final AtomicReference<GoogleHadoopFileSystem> fs = new AtomicReference<>();

  @Before
  public void before() {
    fs.compareAndSet(null, (GoogleHadoopFileSystem) getFileSystem());
  }

  @AfterClass
  public static void cleanup() throws Exception {
    TEST_BUCKET_HELPER.cleanup(fs.get().getGcsFs().getGcs());
  }

  @Override
  protected AbstractFSContract createContract(Configuration conf) {
    return new GoogleContract(conf, TEST_BUCKET_HELPER);
  }

  /** A recursive listing does not check the path, so a missing path is listed as empty. */
  @Override
  public void testListFilesNoDir() throws Throwable {
    Path missing = path("missing");
    assertThrows(FileNotFoundException.class, () -> getFileSystem().listFiles(missing, false));
    assertTrue(ContractTestUtils.toList(getFileSystem().listFiles(missing, true)).isEmpty());
  }

  /** A recursive listing treats the path as a directory, so a file is listed as empty. */
  @Override
  public void testListFilesFileRecursive() throws Throwable {
    Path file = path("listfilesRecursive");
    ContractTestUtils.touch(getFileSystem(), file);
    assertTrue(ContractTestUtils.toList(getFileSystem().listFiles(file, true)).isEmpty());
  }
}
