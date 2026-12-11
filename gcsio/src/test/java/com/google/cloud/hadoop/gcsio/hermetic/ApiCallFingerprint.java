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

package com.google.cloud.hadoop.gcsio.hermetic;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.cloud.hadoop.gcsio.hermetic.ApiCallLedger.RpcType;
import com.google.common.collect.ImmutableMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Immutable snapshot of GCS API call counts and byte counters captured by {@link ApiCallLedger}.
 *
 * <p>Provides fail-closed invariant assertions with compact {@code OP | EXPECTED | ACTUAL | DELTA}
 * diff tables to pinpoint API-call regressions quickly.
 */
public final class ApiCallFingerprint {

  private final ImmutableMap<RpcType, Integer> counts;
  private final int physicalHttpCalls;
  private final int retryCount;
  private final long bytesRead;
  private final long bytesWritten;

  ApiCallFingerprint(
      Map<RpcType, Integer> counts,
      int physicalHttpCalls,
      int retryCount,
      long bytesRead,
      long bytesWritten) {
    this.counts = ImmutableMap.copyOf(checkNotNull(counts, "counts must not be null"));
    this.physicalHttpCalls = physicalHttpCalls;
    this.retryCount = retryCount;
    this.bytesRead = bytesRead;
    this.bytesWritten = bytesWritten;
  }

  public int count(RpcType type) {
    return counts.getOrDefault(type, 0);
  }

  public ImmutableMap<RpcType, Integer> getCounts() {
    return counts;
  }

  public int getPhysicalHttpCalls() {
    return physicalHttpCalls;
  }

  public int getRetryCount() {
    return retryCount;
  }

  public long getBytesRead() {
    return bytesRead;
  }

  public long getBytesWritten() {
    return bytesWritten;
  }

  /** Fails closed if any unclassified HTTP request was observed. */
  public void assertNoUnknownRpcs() {
    int unknown = count(RpcType.UNKNOWN_RPC);
    if (unknown > 0) {
      throw new AssertionError(
          "Observed " + unknown + " unclassified UNKNOWN_RPC call(s); counts=" + counts);
    }
  }

  /**
   * Asserts that observed RPC counts match {@code expected} exactly and no {@link
   * RpcType#UNKNOWN_RPC} calls occurred.
   */
  public void assertMatches(Map<RpcType, Integer> expected) {
    checkNotNull(expected, "expected must not be null");
    assertNoUnknownRpcs();
    Set<RpcType> keys = EnumSet.noneOf(RpcType.class);
    keys.addAll(counts.keySet());
    keys.addAll(expected.keySet());

    boolean mismatch = false;
    StringBuilder diff = new StringBuilder();
    diff.append("API call fingerprint mismatch:\n");
    diff.append(String.format("%-28s | %8s | %8s | %8s%n", "OP", "EXPECTED", "ACTUAL", "DELTA"));
    diff.append("-----------------------------+----------+----------+---------\n");
    for (RpcType op : keys) {
      int exp = expected.getOrDefault(op, 0);
      int act = count(op);
      int delta = act - exp;
      if (delta != 0) {
        mismatch = true;
      }
      diff.append(String.format("%-28s | %8d | %8d | %+8d%n", op, exp, act, delta));
    }
    if (mismatch) {
      throw new AssertionError(diff.toString());
    }
  }
}
