/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.benchmark.full;

import org.apache.flink.benchmark.BenchmarkBase;
import org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark;
import org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark.TypeCase;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.io.IOException;

import static org.apache.flink.table.runtime.typeutils.benchmark.RowDataSerializationTypeMatrixBenchmark.ROWS_PER_INVOCATION;

/**
 * Executor for {@link RowDataSerializationTypeMatrixBenchmark}: one case per logical type and per
 * cost branch within a type, to locate a regression reported by the nightly SQL serialization
 * benchmarks.
 *
 * <p>The matrix runs 140 benchmarks (four methods for each of 35 type cases), so it uses one fork
 * and fewer iterations to keep the nightly job within its timeout.
 */
@Fork(
        value = 1,
        jvmArgsAppend = {
            "-Djava.rmi.server.hostname=127.0.0.1",
            "-Dcom.sun.management.jmxremote.authenticate=false",
            "-Dcom.sun.management.jmxremote.ssl=false",
            "-Dcom.sun.management.jmxremote.ssl"
        })
@Warmup(iterations = 3)
@Measurement(iterations = 5)
public class RowDataSerializationTypeMatrixBenchmarkExecutor extends BenchmarkBase {

    @Param public TypeCase typeCase;

    private RowDataSerializationTypeMatrixBenchmark benchmark;

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*"
                                        + RowDataSerializationTypeMatrixBenchmarkExecutor.class
                                                .getCanonicalName()
                                        + ".*")
                        .build();

        new Runner(options).run();
    }

    @Setup
    public void setUp() {
        benchmark = new RowDataSerializationTypeMatrixBenchmark();
        benchmark.setUp(typeCase);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS_PER_INVOCATION)
    public int sqlTypeSerializeRow() throws IOException {
        return benchmark.serializeRows();
    }

    @Benchmark
    @OperationsPerInvocation(ROWS_PER_INVOCATION)
    public Object[] sqlTypeCopyRow() {
        return benchmark.copyRows();
    }

    @Benchmark
    @OperationsPerInvocation(ROWS_PER_INVOCATION)
    public Object[] sqlTypeCopyField() {
        return benchmark.copyFields();
    }

    @Benchmark
    @OperationsPerInvocation(ROWS_PER_INVOCATION)
    public Object[] sqlTypeSerdeField() throws IOException {
        return benchmark.serializeAndDeserializeFields();
    }
}
