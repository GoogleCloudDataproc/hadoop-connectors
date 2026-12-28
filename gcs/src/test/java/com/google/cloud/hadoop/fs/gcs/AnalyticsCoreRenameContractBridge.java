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

import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemIntegrationHelper;
import com.google.cloud.hadoop.gcsio.GoogleCloudStorageFileSystemIntegrationTest;
import com.google.cloud.hadoop.gcsio.RenameBehavior;

/**
 * Package-private bridge exposing {@link GoogleCloudStorageFileSystemIntegrationTest#renameHelper}
 * to standalone integration tests in {@code com.google.cloud.hadoop.fs.gcs} without inheriting
 * legacy test methods or matching Surefire/Failsafe {@code *Test} discovery patterns.
 */
final class AnalyticsCoreRenameContractBridge extends GoogleCloudStorageFileSystemIntegrationTest {

  private AnalyticsCoreRenameContractBridge() {}

  static void runRenameHelper(
      RenameBehavior behavior,
      String bucketName,
      String otherBucketName,
      GoogleCloudStorageFileSystemIntegrationHelper helper)
      throws Exception {
    renameHelper(behavior, bucketName, otherBucketName, helper);
  }
}
