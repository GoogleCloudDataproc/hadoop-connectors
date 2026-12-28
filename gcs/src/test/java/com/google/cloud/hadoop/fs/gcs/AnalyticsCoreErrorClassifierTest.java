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

import com.google.cloud.storage.StorageException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link AnalyticsCoreErrorClassifier}. */
@RunWith(JUnit4.class)
public class AnalyticsCoreErrorClassifierTest {

  @Test
  public void shouldReturnFalseOnDelete_returnsTrueOnlyForSemanticNotFound() {
    FileNotFoundException plainNotFound = new FileNotFoundException("missing");
    FileNotFoundException with404Cause =
        (FileNotFoundException)
            new FileNotFoundException("Location does not exist: gs://b/a")
                .initCause(new StorageException(404, "Not found"));
    FileNotFoundException withSuppressedNotFound = new FileNotFoundException("missing a");
    withSuppressedNotFound.addSuppressed(new FileNotFoundException("missing b"));

    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(plainNotFound)).isTrue();
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(with404Cause)).isTrue();
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(withSuppressedNotFound))
        .isTrue();
  }

  @Test
  public void shouldReturnFalseOnDelete_returnsFalseForNonSemanticAndSuppressedErrors() {
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(null)).isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                new DirectoryNotEmptyException("gs://b/dir/")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                new AccessDeniedException("gs://b/a")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                new InterruptedIOException("interrupted")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                new java.nio.file.FileAlreadyExistsException("gs://b/a")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                new IOException("Failed while polling recursive deletion")))
        .isFalse();

    FileNotFoundException notFoundWithSuppressedAccessDenied = new FileNotFoundException("missing");
    notFoundWithSuppressedAccessDenied.addSuppressed(new AccessDeniedException("gs://b/secret"));
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(
                notFoundWithSuppressedAccessDenied))
        .isFalse();

    FileNotFoundException nestedSuppressedInterrupt = new FileNotFoundException("outer");
    FileNotFoundException innerNotFound = new FileNotFoundException("inner");
    innerNotFound.addSuppressed(new InterruptedIOException("interrupted"));
    nestedSuppressedInterrupt.addSuppressed(innerNotFound);
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(nestedSuppressedInterrupt))
        .isFalse();
  }

  @Test
  public void shouldReturnFalseOnRename_returnsTrueForSemanticOutcomes() {
    FileNotFoundException notFoundWith404Probe = new FileNotFoundException("src missing");
    notFoundWith404Probe.addSuppressed(new FileNotFoundException("dst probe missing"));

    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(notFoundWith404Probe))
        .isTrue();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new java.nio.file.FileAlreadyExistsException("gs://b/dst")))
        .isTrue();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new org.apache.hadoop.fs.FileAlreadyExistsException("gs://b/dst")))
        .isTrue();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException("Rename dir to self is forbidden: gs://b/d/")))
        .isTrue();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException("Rename to subdir is forbidden: 'gs://b/d/' to 'gs://b/d/sub/'")))
        .isTrue();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException(
                    "Refusing to rename 'gs://b/staging/../victim/x': invalid relative path")))
        .isTrue();
  }

  @Test
  public void shouldReturnFalseOnRename_returnsFalseForNonSemanticAndSuppressedErrors() {
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(null)).isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new AccessDeniedException("gs://b/src")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new InterruptedIOException("interrupted")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException("GoogleHadoopFileSystem has been closed or not initialized.")))
        .isFalse();
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException(
                    "Failed while polling rename of folder gs://b/a/ to gs://b/c/",
                    new StorageException(503, "Unavailable"))))
        .isFalse();
    // Allowlisted message with a cause must still rethrow.
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new IOException(
                    "Refusing to rename 'gs://b/a'", new StorageException(500, "Internal"))))
        .isFalse();
    // Subclass of IOException with allowlisted message must still rethrow.
    assertThat(
            AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(
                new InterruptedIOException("Refusing to rename 'gs://b/a'")))
        .isFalse();

    // RenameUtil.failureOfMoveRecoveryProbe attaching AccessDeniedException on FileNotFound.
    FileNotFoundException moveRecoveryDenied = new FileNotFoundException("src 404");
    moveRecoveryDenied.addSuppressed(new AccessDeniedException("gs://b/dst"));
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(moveRecoveryDenied))
        .isFalse();

    // BatchExecutor attaching a transport failure behind an earlier FileNotFoundException.
    FileNotFoundException batchMixedFailure = new FileNotFoundException("obj1 missing");
    batchMixedFailure.addSuppressed(
        new IOException("Failed to move gs://b/obj2", new StorageException(412, "Precondition")));
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(batchMixedFailure)).isFalse();
  }

  @Test
  public void suppressedCycle_terminatesSafely() {
    FileNotFoundException e1 = new FileNotFoundException("a");
    FileNotFoundException e2 = new FileNotFoundException("b");
    e1.addSuppressed(e2);
    e2.addSuppressed(e1);

    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnDelete(e1)).isTrue();
    assertThat(AnalyticsCoreErrorClassifier.shouldReturnFalseOnRename(e1)).isTrue();
  }
}
