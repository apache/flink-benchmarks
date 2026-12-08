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

import org.apache.flink.benchmark.functions.IntegerLongSource;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.util.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

public class StateBackendBenchmarkBase extends BenchmarkBase {
    public enum StateBackend {
        MEMORY,
        FS,
        FS_ASYNC,
        ROCKS,
        ROCKS_INC
    }

    public static class StateBackendContext extends FlinkEnvironmentContext {

        public final File checkpointDir;

        public final int numberOfElements = 1000;

        public DataStreamSource<IntegerLongSource.Record> source;

        public StateBackendContext() {
            try {
                checkpointDir = Files.createTempDirectory("bench-").toFile();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        public void setUp(StateBackend stateBackend, long recordsPerInvocation) throws IOException {
            try {
                super.setUp();
            } catch (Exception e) {
                e.printStackTrace();
            }

            Configuration configuration = Configuration.fromMap(env.getConfiguration().toMap());
            String checkpointDataUri = Path.fromLocalFile(checkpointDir).toString();
            switch (stateBackend) {
                case MEMORY:
                    configuration.set(StateBackendOptions.STATE_BACKEND, "hashmap");
                    configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "jobmanager");
                    break;
                case FS:
                    configuration.set(StateBackendOptions.STATE_BACKEND, "hashmap");
                    configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
                    configuration.set(
                            CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDataUri);
                    break;
                case ROCKS:
                    configuration.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
                    configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
                    configuration.set(
                            CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDataUri);
                    configuration.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, false);
                    break;
                case ROCKS_INC:
                    configuration.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
                    configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
                    configuration.set(
                            CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDataUri);
                    configuration.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
                    break;
                default:
                    throw new UnsupportedOperationException(
                            "Unknown state backend: " + stateBackend);
            }
            // The job configuration overrides the state backend of the cluster configuration.
            env.configure(configuration);

            // default character
            // env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
            source = env.addSource(new IntegerLongSource(numberOfElements, recordsPerInvocation));
        }

        @Override
        public void tearDown() throws Exception {
            super.tearDown();
            FileUtils.deleteDirectory(checkpointDir);
        }
    }
}
