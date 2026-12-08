/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.state.benchmark.ttl;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.state.benchmark.StateBenchmarkBase.KeyValue;
import org.apache.flink.state.benchmark.ttl.TtlStateBenchmarkBase.ExpiredTimeOptions;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;

import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.StateBackendType.HEAP;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Checks how TTL benchmark setup positions the clock after seeding. */
public class TtlStateBenchmarkClockTest {

    @Rule public final TemporaryFolder directory = new TemporaryFolder();

    @Test
    public void mapEntriesExpireOnFirstClockStepAfterTrialSetup() throws Exception {
        TtlMapStateBenchmark benchmark =
                new TtlMapStateBenchmark() {
                    {
                        backendType = HEAP;
                    }

                    @Override
                    protected File getStateDataDir() {
                        return directory.getRoot();
                    }

                    @Override
                    protected void setTtlWhenInitialization() {
                        timeProvider.setCurrentTimestamp(1L);
                    }
                };
        configureTtl(benchmark);
        benchmark.setUp(1);
        try {
            KeyValue key = new KeyValue();
            assertNotNull(benchmark.mapGet(key));
            benchmark.setUpPerIteration();
            assertNull(benchmark.mapGet(key));
        } finally {
            benchmark.tearDown();
        }
    }

    @Test
    public void listEntriesExpireOnFirstClockStepAfterReseeding() throws Exception {
        TtlListStateBenchmark benchmark =
                new TtlListStateBenchmark() {
                    {
                        backendType = HEAP;
                    }

                    @Override
                    protected File getStateDataDir() {
                        return directory.getRoot();
                    }

                    @Override
                    protected void setTtlWhenInitialization() {
                        // The first key expires on the first step, the second is still live.
                        timeProvider.setCurrentTimestamp(
                                keyedStateBackend.getCurrentKey() == 0L ? 1L : 60_000L);
                    }
                };
        configureTtl(benchmark);
        benchmark.setUp();
        try {
            benchmark.setUpPerIteration(2);
            KeyValue key = new KeyValue();
            key.setUpKey = 0L;
            assertFalse(benchmark.listGet(key).iterator().hasNext());
            key.setUpKey = 1L;
            assertTrue(benchmark.listGet(key).iterator().hasNext());
        } finally {
            benchmark.tearDown();
        }
    }

    private static void configureTtl(TtlStateBenchmarkBase benchmark) {
        benchmark.expiredOption = ExpiredTimeOptions.Expire3PercentPerIteration;
        benchmark.updateType = StateTtlConfig.UpdateType.OnCreateAndWrite;
        benchmark.stateVisibility = StateTtlConfig.StateVisibility.NeverReturnExpired;
    }
}
