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
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.util.LoggingUrlRedactor;
import com.google.cloud.storage.StorageException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class UploadIdRedactorTest {

  private static final String UPLOAD_ID_FIELD = "upload_id: " + FakeUploadFailure.UPLOAD_ID;
  private static final String DIGESTED_UPLOAD_ID_FIELD =
      "upload_id: " + LoggingUrlRedactor.digestToken(FakeUploadFailure.UPLOAD_ID);

  @Test
  public void redact_withoutUploadId_returnsSameInstance() {
    StorageException failure =
        new StorageException(503, "backend error", "backendError", new IOException("timeout"));

    assertThat(UploadIdRedactor.redact(failure)).isSameInstanceAs(failure);
  }

  @Test
  public void redact_storageException_keepsStackTraceAndCauseWithoutUploadId() {
    StatusRuntimeException cause = Status.ABORTED.asRuntimeException();
    StorageException failure =
        new StorageException(
            FakeUploadFailure.CODE, UPLOAD_ID_FIELD, FakeUploadFailure.REASON, cause);

    Throwable redacted = UploadIdRedactor.redact(failure);

    FakeUploadFailure.assertKeepsCodeAndReason(redacted);
    assertThat(redacted).hasMessageThat().isEqualTo(DIGESTED_UPLOAD_ID_FIELD);
    assertThat(redacted.getStackTrace()).isEqualTo(failure.getStackTrace());
    assertThat(redacted.getCause()).isSameInstanceAs(cause);
  }

  @Test
  public void redactForRethrow_ioException_returnsIOExceptionWithStorageExceptionCause() {
    IOException failure = new IOException(FakeUploadFailure.newStorageException());

    IOException redacted = UploadIdRedactor.redactForRethrow(failure);

    FakeUploadFailure.assertHasOnlyDigestOfUploadId(redacted);
    FakeUploadFailure.assertKeepsCodeAndReason(redacted.getCause());
  }

  @Test
  public void redactForRethrow_storageException_throwsStorageException() {
    StorageException failure = FakeUploadFailure.newStorageException();

    StorageException thrown =
        assertThrows(StorageException.class, () -> UploadIdRedactor.redactForRethrow(failure));

    FakeUploadFailure.assertHasOnlyDigestOfUploadId(thrown);
    FakeUploadFailure.assertKeepsCodeAndReason(thrown);
  }

  @Test
  public void redactForRethrow_otherUncheckedExceptionWithUploadId_returnsIOException() {
    IllegalStateException failure = new IllegalStateException(UPLOAD_ID_FIELD);

    IOException redacted = UploadIdRedactor.redactForRethrow(failure);

    FakeUploadFailure.assertHasOnlyDigestOfUploadId(redacted);
    assertThat(redacted).hasMessageThat().contains(IllegalStateException.class.getName());
  }

  @Test
  public void redactForRethrow_uncheckedExceptionWithoutUploadId_throwsSameInstance() {
    IllegalStateException failure = new IllegalStateException("channel is closed");

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> UploadIdRedactor.redactForRethrow(failure));

    assertThat(thrown).isSameInstanceAs(failure);
  }
}
