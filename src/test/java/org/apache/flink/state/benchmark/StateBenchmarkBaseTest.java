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

package org.apache.flink.state.benchmark;

import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.KeyedStateBackend;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.StateBackendType.HEAP;
import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.cleanUp;
import static org.apache.flink.state.benchmark.StateBackendBenchmarkUtils.getValueState;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** Tests for the state backend used by the benchmarks. */
public class StateBenchmarkBaseTest {

    @Rule public final TemporaryFolder directory = new TemporaryFolder();

    @Test
    public void usesSuppliedTtlClock() throws Exception {
        StateBenchmarkBase benchmark =
                new StateBenchmarkBase() {
                    @Override
                    protected File getStateDataDir() {
                        return directory.getRoot();
                    }
                };
        benchmark.backendType = HEAP;
        AtomicLong clock = new AtomicLong(1000);
        KeyedStateBackend<Long> backend = benchmark.createKeyedStateBackend(clock::get);
        try {
            ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("value", Long.class);
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofSeconds(1)).build());
            ValueState<Long> state = getValueState(backend, descriptor);
            backend.setCurrentKey(1L);
            state.update(42L);

            clock.set(1999);
            assertEquals(Long.valueOf(42L), state.value());
            clock.set(2000);
            assertNull(state.value());
        } finally {
            cleanUp(backend);
        }
    }
}
