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

package com.google.cloud.hadoop.gcsio;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.hadoop.util.LoggingUrlRedactor;
import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import java.io.IOException;

/**
 * Upload failures built by hand in the message formats of java-storage's {@code
 * UploadFailureScenario}, which is not visible outside of its package.
 */
final class FakeUploadFailure {

  static final String UPLOAD_ID = "FAKE-UPLOAD-ID_abc-123";
  static final int CODE = 0;
  static final String REASON = "dataLoss";

  private static final String GRPC_MESSAGE =
      "Client side data loss detected. Attempt to append to a upload session with an offset higher"
          + " than the backend has\n"
          + "\t|> x-goog-request-params: bucket=projects/_/buckets/fake-bucket\n"
          + "\t|> [\n"
          + "\t|> \tcom.google.storage.v2.WriteObjectRequest{\n"
          + ("\t|> \t\tupload_id: " + UPLOAD_ID + "\n")
          + "\t|> \t\twrite_offset: 10\n"
          + "\t|> \t}\n"
          + "\t|> ]\n"
          + "\t|  \n"
          + "\t|< com.google.storage.v2.WriteObjectResponse{\n"
          + "\t|< \tpersisted_size: 5\n"
          + "\t|< }\n"
          + "\t|  ";

  private static final String HTTP_MESSAGE =
      "Client side data loss detected. Attempt to append to a upload session with an offset higher"
          + " than the backend has\n"
          + "\t|> PUT https://storage.googleapis.com/upload/storage/v1/b/fake-bucket/o"
          + ("?uploadType=resumable&upload_id=" + UPLOAD_ID + "\n")
          + "\t|> content-range: bytes 0-2/*\n"
          + "\t|  \n"
          + "\t|< HTTP/1.1 503\n"
          + "\t|< content-type: application/json\n"
          + ("\t|< x-guploader-uploadid: " + UPLOAD_ID + "\n")
          + "\t|  ";

  private FakeUploadFailure() {}

  /**
   * Returns a failure with the upload id in its own message, in its cause and in a suppressed
   * exception.
   */
  static StorageException newStorageException() {
    StorageException failure =
        new StorageException(
            CODE, GRPC_MESSAGE, REASON, new IOException("upload_id=" + UPLOAD_ID + " failed"));
    failure.addSuppressed(new StorageException(CODE, HTTP_MESSAGE, REASON, /* cause= */ null));
    return failure;
  }

  static void assertHasOnlyDigestOfUploadId(Throwable thrown) {
    String messagesOfAllThrowables = Throwables.getStackTraceAsString(thrown);
    assertThat(messagesOfAllThrowables).doesNotContain(UPLOAD_ID);
    assertThat(messagesOfAllThrowables)
        .contains("upload_id: " + LoggingUrlRedactor.digestToken(UPLOAD_ID));
  }

  static void assertKeepsCodeAndReason(Throwable thrown) {
    assertThat(thrown).isInstanceOf(StorageException.class);
    assertThat(((StorageException) thrown).getCode()).isEqualTo(CODE);
    assertThat(((StorageException) thrown).getReason()).isEqualTo(REASON);
  }
}
