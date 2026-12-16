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

package org.apache.flink.benchmark;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.configuration.AlgorithmOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedMultiInput;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.SplittableIterator;

import org.junit.Assert;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Objects;
import java.util.Random;
import java.util.Set;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.openjdk.jmh.annotations.Scope.Thread;

/**
 * Benchmarks for sorting bounded inputs with large records that exercise both {@code
 * SpillingThread} ({@code > 10 MiB} records fitting in a sort buffer) and {@code
 * SorterInputGateway} (records exceeding a sort buffer's capacity) concurrently.
 */
@OutputTimeUnit(SECONDS)
public class LargeRecordSortingBenchmarks extends BenchmarkBase {

    private static final int RECORDS_PER_INVOCATION = 16;
    private static final int SPILLING_THREAD_RECORD_SIZE = 11 * 1024 * 1024;
    private static final int GATEWAY_RECORD_SIZE = 65 * 1024 * 1024;

    private static final TupleTypeInfo<Tuple2<Integer, byte[]>> RECORD_TYPE_INFO =
            new TupleTypeInfo<>(Types.INT, PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);

    public static void main(String[] args) throws RunnerException {
        Options options =
                new OptionsBuilder()
                        .verbosity(VerboseMode.NORMAL)
                        .include(
                                ".*" + LargeRecordSortingBenchmarks.class.getCanonicalName() + ".*")
                        .build();

        new Runner(options).run();
    }

    @Benchmark
    @OperationsPerInvocation(value = RECORDS_PER_INVOCATION)
    public void sortedOneInputLargeRecords(LargeRecordSortingContext context) throws Exception {
        StreamExecutionEnvironment env = context.env;

        DataStreamSource<Tuple2<Integer, byte[]>> elements =
                env.fromParallelCollection(
                        new LargeRecordInputGenerator(RECORDS_PER_INVOCATION), RECORD_TYPE_INFO);

        SingleOutputStreamOperator<Long> counts =
                elements.keyBy(element -> element.f0)
                        .transform(
                                "Asserting large record operator",
                                BasicTypeInfo.LONG_TYPE_INFO,
                                new AssertingOperator());

        counts.addSink(new DiscardingSink<>());
        context.execute();
    }

    @Benchmark
    @OperationsPerInvocation(value = RECORDS_PER_INVOCATION)
    public void sortedTwoInputLargeRecords(TwoInputLargeRecordSortingContext context)
            throws Exception {
        StreamExecutionEnvironment env = context.env;

        DataStreamSource<Tuple2<Integer, byte[]>> elements1 =
                env.fromParallelCollection(
                        new LargeRecordInputGenerator(RECORDS_PER_INVOCATION / 2),
                        RECORD_TYPE_INFO);

        DataStreamSource<Tuple2<Integer, byte[]>> elements2 =
                env.fromParallelCollection(
                        new LargeRecordInputGenerator(RECORDS_PER_INVOCATION / 2),
                        RECORD_TYPE_INFO);

        SingleOutputStreamOperator<Long> counts =
                elements1
                        .connect(elements2)
                        .keyBy(element -> element.f0, element -> element.f0)
                        .transform(
                                "Asserting large record two-input operator",
                                BasicTypeInfo.LONG_TYPE_INFO,
                                new AssertingTwoInputOperator());

        counts.addSink(new DiscardingSink<>());
        context.execute();
    }

    @State(Thread)
    public static class LargeRecordSortingContext extends FlinkEnvironmentContext {
        @Override
        protected int getNumberOfSlotsPerTaskManager() {
            return 1;
        }

        @Override
        protected Configuration createConfiguration() {
            Configuration configuration = super.createConfiguration();
            configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
            configuration.set(AlgorithmOptions.USE_LARGE_RECORDS_HANDLER, true);
            configuration.set(AlgorithmOptions.SORT_SPILLING_THRESHOLD, 0.01f);
            // 128 MiB managed memory for 1 slot -> > 100 MiB sort memory so ExternalSorter
            // allocates 2 sort buffers of ~60 MiB each (> 10 MiB LARGE_RECORD_THRESHOLD).
            configuration.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.ofMebiBytes(128));
            return configuration;
        }
    }

    @State(Thread)
    public static class TwoInputLargeRecordSortingContext extends LargeRecordSortingContext {
        @Override
        protected Configuration createConfiguration() {
            Configuration configuration = super.createConfiguration();
            // 256 MiB split across 2 inputs -> 128 MiB per input (2 sort buffers of ~60 MiB each).
            configuration.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.ofMebiBytes(256));
            return configuration;
        }
    }

    private static final class ProcessedKeysOrderAsserter implements Serializable {
        private final Set<Integer> seenKeys = new HashSet<>();
        private long seenRecords = 0;
        private Integer currentKey = null;

        public void processElement(Tuple2<Integer, byte[]> element) {
            this.seenRecords++;
            Integer key = element.f0;
            if (!Objects.equals(key, currentKey)) {
                if (!seenKeys.add(key)) {
                    Assert.fail("Received an out of order key: " + key);
                }
                currentKey = key;
            }
        }

        public long getSeenRecords() {
            return seenRecords;
        }
    }

    private static class AssertingOperator extends AbstractStreamOperator<Long>
            implements OneInputStreamOperator<Tuple2<Integer, byte[]>, Long>, BoundedOneInput {
        private final ProcessedKeysOrderAsserter asserter = new ProcessedKeysOrderAsserter();

        @Override
        public void processElement(StreamRecord<Tuple2<Integer, byte[]>> element) {
            asserter.processElement(element.getValue());
        }

        @Override
        public void endInput() {
            output.collect(new StreamRecord<>(asserter.getSeenRecords()));
        }
    }

    private static class AssertingTwoInputOperator extends AbstractStreamOperator<Long>
            implements TwoInputStreamOperator<
                            Tuple2<Integer, byte[]>, Tuple2<Integer, byte[]>, Long>,
                    BoundedMultiInput {
        private final ProcessedKeysOrderAsserter asserter = new ProcessedKeysOrderAsserter();
        private boolean input1Finished = false;
        private boolean input2Finished = false;

        @Override
        public void processElement1(StreamRecord<Tuple2<Integer, byte[]>> element) {
            asserter.processElement(element.getValue());
        }

        @Override
        public void processElement2(StreamRecord<Tuple2<Integer, byte[]>> element) {
            asserter.processElement(element.getValue());
        }

        @Override
        public void endInput(int inputId) {
            if (inputId == 1) {
                input1Finished = true;
            }
            if (inputId == 2) {
                input2Finished = true;
            }
            if (input1Finished && input2Finished) {
                output.collect(new StreamRecord<>(asserter.getSeenRecords()));
            }
        }
    }

    private static class LargeRecordInputGenerator
            extends SplittableIterator<Tuple2<Integer, byte[]>> {

        private static final byte[] SPILLING_THREAD_PAYLOAD = new byte[SPILLING_THREAD_RECORD_SIZE];
        private static final byte[] GATEWAY_PAYLOAD = new byte[GATEWAY_RECORD_SIZE];

        static {
            Random random = new Random(42);
            random.nextBytes(SPILLING_THREAD_PAYLOAD);
            random.nextBytes(GATEWAY_PAYLOAD);
        }

        private final long numberOfRecords;
        private long generatedRecords;

        private LargeRecordInputGenerator(long numberOfRecords) {
            this.numberOfRecords = numberOfRecords;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Iterator<Tuple2<Integer, byte[]>>[] split(int numPartitions) {
            long numberOfRecordsPerPartition = numberOfRecords / numPartitions;
            long remainder = numberOfRecords % numPartitions;
            Iterator<Tuple2<Integer, byte[]>>[] iterators = new Iterator[numPartitions];

            for (int i = 0; i < numPartitions - 1; i++) {
                iterators[i] = new LargeRecordInputGenerator(numberOfRecordsPerPartition);
            }

            iterators[numPartitions - 1] =
                    new LargeRecordInputGenerator(numberOfRecordsPerPartition + remainder);

            return iterators;
        }

        @Override
        public int getMaximumNumberOfSplits() {
            return (int) Math.min(numberOfRecords, Integer.MAX_VALUE);
        }

        @Override
        public boolean hasNext() {
            return generatedRecords < numberOfRecords;
        }

        @Override
        public Tuple2<Integer, byte[]> next() {
            if (hasNext()) {
                long idx = generatedRecords++;
                int key = (int) (numberOfRecords - idx);
                byte[] payload = (idx % 2 == 0) ? SPILLING_THREAD_PAYLOAD : GATEWAY_PAYLOAD;
                return Tuple2.of(key, payload);
            }
            return null;
        }
    }
}
