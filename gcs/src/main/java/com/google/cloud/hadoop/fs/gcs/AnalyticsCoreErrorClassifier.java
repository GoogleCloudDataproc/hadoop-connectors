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

import com.google.common.collect.ImmutableList;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Fail-closed classifier for {@link IOException}s thrown by GCS Analytics Core {@code delete} and
 * {@code rename} operations.
 *
 * <p>Analytics Core uses {@code java-storage} ({@code StorageException}) and Storage Control
 * ({@code ApiException}) rather than Apiary {@code HttpResponseException}, so {@link
 * com.google.cloud.hadoop.util.ApiErrorExtractor#requestFailure(IOException)} does not recognize
 * its transport, permission, timeout, or closed-client failures. This classifier defaults to
 * rethrowing and returns {@code true} (meaning {@code FileSystem#delete} or {@code
 * FileSystem#rename} should return {@code false}) only for strictly semantic outcomes whose
 * suppressed exception tree contains no non-semantic failures.
 */
final class AnalyticsCoreErrorClassifier {

  private static final ImmutableList<String> RENAME_SEMANTIC_IO_EXCEPTION_PREFIXES =
      ImmutableList.of(
          "Rename dir to self is forbidden:",
          "Rename to subdir is forbidden:",
          "Refusing to rename ");

  private AnalyticsCoreErrorClassifier() {}

  /**
   * Returns {@code true} if {@code GoogleHadoopFileSystem#delete} should swallow {@code e} and
   * return {@code false}, or {@code false} if {@code e} must be rethrown.
   */
  static boolean shouldReturnFalseOnDelete(@Nullable IOException e) {
    if (!(e instanceof FileNotFoundException)) {
      return false;
    }
    return !hasNonSemanticSuppressed(e, /* allowRenameSemantic= */ false);
  }

  /**
   * Returns {@code true} if {@code GoogleHadoopFileSystem#rename} should swallow {@code e} and
   * return {@code false}, or {@code false} if {@code e} must be rethrown.
   */
  static boolean shouldReturnFalseOnRename(@Nullable IOException e) {
    if (e == null || !isRenameSemanticFailure(e)) {
      return false;
    }
    return !hasNonSemanticSuppressed(e, /* allowRenameSemantic= */ true);
  }

  private static boolean hasNonSemanticSuppressed(Throwable root, boolean allowRenameSemantic) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    visited.add(root);
    return hasNonSemanticSuppressedDfs(root, allowRenameSemantic, visited);
  }

  private static boolean hasNonSemanticSuppressedDfs(
      Throwable current, boolean allowRenameSemantic, Set<Throwable> visited) {
    for (Throwable suppressed : current.getSuppressed()) {
      if (suppressed == null || !visited.add(suppressed)) {
        continue;
      }
      boolean isSemantic =
          allowRenameSemantic
              ? isRenameSemanticFailure(suppressed)
              : (suppressed instanceof FileNotFoundException);
      if (!isSemantic) {
        return true;
      }
      if (hasNonSemanticSuppressedDfs(suppressed, allowRenameSemantic, visited)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isRenameSemanticFailure(Throwable t) {
    if (t instanceof FileNotFoundException
        || t instanceof java.nio.file.FileAlreadyExistsException
        || t instanceof org.apache.hadoop.fs.FileAlreadyExistsException) {
      return true;
    }
    if (t.getClass() == IOException.class && t.getCause() == null) {
      String message = t.getMessage();
      if (message != null) {
        for (String prefix : RENAME_SEMANTIC_IO_EXCEPTION_PREFIXES) {
          if (message.startsWith(prefix)) {
            return true;
          }
        }
      }
    }
    return false;
  }
}
