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

import java.time.Duration;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Configure equivalent recovery tests through the APIs of the selected runtime. */
public final class FlinkTestRuntime {
    private FlinkTestRuntime() {}

    public static void restart(StreamExecutionEnvironment env, int attempts, long delayMillis) {
        Configuration config = new Configuration();
        config.set(RestartStrategyOptions.RESTART_STRATEGY, attempts == 0 ? "none" : "fixed-delay");
        if (attempts > 0) {
            config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, attempts);
            config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(delayMillis));
        }
        env.configure(config);
    }

    public static void checkpoints(StreamExecutionEnvironment env, String directory) {
        env.configure(new Configuration().set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, directory));
    }

    public static <T> TypeSerializer<T> serializer(TypeInformation<T> type) {
        return type.createSerializer(new SerializerConfigImpl());
    }

    public static <T> boolean compatible(TypeSerializer<T> serializer) {
        return serializer.snapshotConfiguration().resolveSchemaCompatibility(
                serializer.snapshotConfiguration()).isCompatibleAsIs();
    }
}
