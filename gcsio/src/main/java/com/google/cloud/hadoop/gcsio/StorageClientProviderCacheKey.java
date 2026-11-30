/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.hadoop.gcsio;

import com.google.auth.Credentials;
import com.google.auto.value.AutoValue;
import com.google.cloud.hadoop.util.AccessBoundary;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.common.base.Equivalence;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.function.Function;
import javax.annotation.Nullable;

@AutoValue
public abstract class StorageClientProviderCacheKey {

  public static StorageClientProviderCacheKey.Builder builder() {
    return new AutoValue_StorageClientProviderCacheKey.Builder();
  }

  /** Whether tracing is requested. */
  public abstract boolean getIsTracingEnabled();

  /**
   * Credentials to use for the GCS client, otherwise null. Compared by identity, so a client is
   * shared only by callers that pass the same credentials object.
   */
  @Nullable
  public abstract Equivalence.Wrapper<Credentials> getCredentials();

  /**
   * Function that provides downscoped tokens for authenticating with the GCS backend, or null if
   * downscoped tokens are not used. Compared by identity, so a client is shared only by callers
   * that pass the same function object.
   */
  @Nullable
  public abstract Equivalence.Wrapper<Function<List<AccessBoundary>, String>>
      getDownscopedAccessTokenFn();

  @Nullable
  public abstract ImmutableMap<String, String> getHttpHeaders();

  @Nullable
  public abstract AsyncWriteChannelOptions getWriteChannelOptions();

  @Nullable
  public abstract String getProjectId();

  public abstract boolean getIsDirectPathPreferred();

  /** Universe domain to target, or null for the default Google universe (googleapis.com). */
  @Nullable
  public abstract String getUniverseDomain();

  public abstract StorageClientProviderCacheKey.Builder toBuilder();

  @AutoValue.Builder
  public abstract static class Builder {
    public abstract Builder setIsTracingEnabled(boolean value);

    public abstract Builder setCredentials(@Nullable Equivalence.Wrapper<Credentials> value);

    public abstract Builder setDownscopedAccessTokenFn(
        @Nullable Equivalence.Wrapper<Function<List<AccessBoundary>, String>> value);

    public abstract Builder setHttpHeaders(ImmutableMap<String, String> value);

    public abstract Builder setWriteChannelOptions(AsyncWriteChannelOptions value);

    public abstract Builder setProjectId(String value);

    public abstract Builder setIsDirectPathPreferred(boolean value);

    public abstract Builder setUniverseDomain(@Nullable String value);

    public abstract StorageClientProviderCacheKey build();
  }
}
