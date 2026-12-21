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

import com.google.cloud.hadoop.util.LoggingUrlRedactor;
import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import java.io.IOException;
import javax.annotation.Nullable;

/**
 * Replaces raw resumable upload IDs in the exceptions of java-storage uploads with the digest that
 * the trace log prints for the same upload.
 */
final class UploadIdRedactor {

  private UploadIdRedactor() {}

  /**
   * Returns {@code throwable} itself if it carries no upload ID, or a copy with digested upload
   * IDs. A {@link StorageException} keeps its type, code and reason, and an {@link IOException}
   * stays an {@link IOException}.
   */
  static Throwable redact(Throwable throwable) {
    return LoggingUrlRedactor.redactThrowable(throwable, UploadIdRedactor::copy);
  }

  /**
   * Returns the {@link IOException} to throw in place of {@code exception}, without raw upload IDs.
   * Throws it instead if it is an unchecked exception.
   */
  static IOException redactForRethrow(Exception exception) {
    Throwable redacted = redact(exception);
    Throwables.throwIfUnchecked(redacted);
    return redacted instanceof IOException ? (IOException) redacted : new IOException(redacted);
  }

  @Nullable
  private static Throwable copy(
      Throwable original, @Nullable String message, @Nullable Throwable cause) {
    if (original instanceof StorageException) {
      StorageException storageException = (StorageException) original;
      return new StorageException(
          storageException.getCode(), message, storageException.getReason(), cause);
    }
    if (original instanceof IOException) {
      return new IOException(message, cause);
    }
    return null;
  }
}
