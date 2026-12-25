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

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;

/** Compile-time bridge for runtime APIs that changed across the major version boundary. */
public final class FlinkRuntime {
    private FlinkRuntime() {}

    public static int subtask(RuntimeContext context) {
        return context.getTaskInfo().getIndexOfThisSubtask();
    }

    public static int parallelism(RuntimeContext context) {
        return context.getTaskInfo().getNumberOfParallelSubtasks();
    }

    public static int writerSubtask(org.apache.flink.api.connector.sink2.WriterInitContext context) {
        return context.getTaskInfo().getIndexOfThisSubtask();
    }

    public static boolean checkpointingEnabled(StreamConfig stream, StreamTask<?, ?> task) {
        return org.apache.flink.configuration.CheckpointingOptions.isCheckpointingEnabled(
                task.getEnvironment().getJobConfiguration());
    }

    // A bare CatalogTable may return null from getSchema() outside the planner.
    public static ResolvedCatalogTable catalogTable(
            ResolvedSchema resolved, String comment, List<String> partitions, Map<String, String> options) {
        Schema schema = Schema.newBuilder().fromResolvedSchema(resolved).build();
        CatalogTable table = CatalogTable.newBuilder().schema(schema).comment(comment)
                .partitionKeys(partitions).options(options).build();
        return new ResolvedCatalogTable(table, resolved);
    }

    public abstract static class WriteFunction<I> extends ProcessFunction<I, Object> {
        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext parameters) throws IOException {
            openWriter();
        }

        protected abstract void openWriter() throws IOException;
    }
}
