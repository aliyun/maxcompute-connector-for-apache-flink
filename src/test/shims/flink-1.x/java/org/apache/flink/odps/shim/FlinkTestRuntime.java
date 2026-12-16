/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and limitations.
 */
package org.apache.flink.odps.shim;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Configure equivalent recovery tests through the APIs of the selected runtime. */
public final class FlinkTestRuntime {
    private FlinkTestRuntime() {}

    public static void restart(StreamExecutionEnvironment env, int attempts, long delayMillis) {
        env.setRestartStrategy(attempts == 0 ? RestartStrategies.noRestart()
                : RestartStrategies.fixedDelayRestart(attempts, delayMillis));
    }

    public static void checkpoints(StreamExecutionEnvironment env, String directory) {
        env.getCheckpointConfig().setCheckpointStorage(directory);
    }

    public static <T> TypeSerializer<T> serializer(TypeInformation<T> type) {
        return type.createSerializer(new ExecutionConfig());
    }

    public static <T> boolean compatible(TypeSerializer<T> serializer) {
        return serializer.snapshotConfiguration().resolveSchemaCompatibility(
                serializer).isCompatibleAsIs();
    }
}
