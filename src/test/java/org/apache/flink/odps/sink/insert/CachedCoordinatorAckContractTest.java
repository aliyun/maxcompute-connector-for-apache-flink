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

package org.apache.flink.odps.sink.insert;

import static org.junit.Assert.*;

import com.aliyun.odps.table.DataSchema;
import com.aliyun.odps.table.TableIdentifier;
import com.aliyun.odps.table.write.WriterCommitMessage;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.sink.event.SinkTaskEvent;
import org.apache.flink.odps.sink.event.TaskAckEvent;
import org.apache.flink.odps.sink.utils.AsyncExecuteThread;
import org.apache.flink.odps.sink.utils.ActiveSessionInfo;
import org.apache.flink.odps.sink.utils.WriterStatus;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsMetaDataProvider;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.*;

import static org.apache.flink.odps.table.OdpsOptions.RETRY_DELAY_MILLIS;
import static org.apache.flink.odps.table.OdpsOptions.RETRY_MAX_TIMES;

/** A finished task must not receive checkpoint ACKs; pending-end tasks still need them. */
public class CachedCoordinatorAckContractTest {
    @Test(timeout = 5000)
    public void boundedCommitAcknowledgesOnlyItsWriters() throws Exception {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("currentParallelism")) return 3;
                                    if (method.getName().equals("failJob"))
                                        failures.add((Throwable) args[0]);
                                    return null;
                                });
        try (StubCoordinator coordinator = new StubCoordinator(context)) {
            coordinator.start();
            int[] delivered = new int[3];
            coordinator.configure(delivered);
            coordinator.clearCompletionMarkers();
            coordinator.inputCommitted(0, Long.MAX_VALUE);
            coordinator.reportBoundedWrite(1);
            coordinator.reportBoundedWrite(2);

            assertEquals(1, coordinator.requests.size());
            AsyncExecuteThread.CommitRequest commit =
                    (AsyncExecuteThread.CommitRequest) coordinator.requests.get(0);
            commit.requestDone(null);
            coordinator.drain();

            assertArrayEquals(new int[] {0, 1, 1}, delivered);
            assertTrue(failures.toString(), failures.isEmpty());
        }
    }

    @Test(timeout = 5000)
    public void endedEmptyTaskRetainsTheSharedSessionsCheckpoint() throws Exception {
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (p, m, a) -> m.getName().equals("currentParallelism") ? 3 : null);
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            coordinator.configure(new int[3]);
            coordinator.addPendingSession(5);
            coordinator.inputCommitted(1, 6);
            coordinator.drain();
            assertEquals(1, coordinator.requests.size());
            assertEquals(5, coordinator.requests.get(0).getCheckpointId());
        } finally {
            coordinator.close();
        }
    }

    @Test(timeout = 5000)
    public void endedTaskDoesNotHoldLaterCheckpointAck() throws Exception {
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) ->
                                        method.getName().equals("currentParallelism") ? 3 : null);
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            int[] delivered = new int[3];
            coordinator.configure(delivered);
            coordinator.success(2, 6);
            coordinator.inputCommitted(1, 6);
            coordinator.drain();
            assertArrayEquals(new int[] {0, 0, 1}, delivered);
        } finally {
            coordinator.close();
        }
    }

    @Test(timeout = 5000)
    public void checkpointAckSkipsFinishedTaskButUnblocksPendingEndTask() throws Exception {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("currentParallelism")) return 3;
                                    if (method.getName().equals("failJob"))
                                        failures.add((Throwable) args[0]);
                                    return null;
                                });
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            int[] delivered = new int[3];
            coordinator.configure(delivered);
            coordinator.success(2, 5);
            coordinator.notifyCheckpointComplete(5);
            coordinator.success(1, 5);
            coordinator.drain();
            assertArrayEquals(new int[] {0, 1, 1}, delivered);
            assertTrue("coordinator failure " + failures, failures.isEmpty());
        } finally {
            coordinator.close();
        }
    }

    @Test(timeout = 5000)
    public void failedSharedWriterRequestsGlobalReset() throws Exception {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("currentParallelism")) return 3;
                                    if (method.getName().equals("failJob"))
                                        failures.add((Throwable) args[0]);
                                    return null;
                                });
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            java.io.IOException exhausted = new java.io.IOException("upload retries exhausted");
            coordinator.executionAttemptFailed(1, 0, exhausted);
            assertEquals(1, failures.size());
            assertSame(exhausted, failures.get(0).getCause());
            coordinator.executionAttemptFailed(2, 0, null);
            assertEquals(
                    "cancellation notification must not request another restart",
                    1,
                    failures.size());
        } finally {
            coordinator.close();
        }
    }

    @Test(timeout = 5000)
    public void retriesTransientCommitAgainstSameSession() throws Exception {
        try (StubCoordinator coordinator = startCommitCoordinator()) {
            coordinator.failFirstCommit = true;
            coordinator.nextCommit().execute();
            assertEquals(Arrays.asList("original", "original"), coordinator.commitAttempts);
            assertTrue(coordinator.requests.isEmpty());
        }
    }

    @Test(timeout = 5000)
    public void replacementWaitsForEveryOriginalWriterAfterEndOfInput() throws Exception {
        try (StubCoordinator coordinator = startCommitCoordinator()) {
            AsyncExecuteThread.CommitRequest original = coordinator.nextCommit();
            coordinator.reportEndOfInput(0);
            coordinator.reportEndOfInput(1);
            original.requestDone(new IOException("Original session unavailable"));
            coordinator.drain();

            assertEquals(1, coordinator.requests.size());
            AsyncExecuteThread.BootstrapRequest replacement =
                    (AsyncExecuteThread.BootstrapRequest) coordinator.requests.remove(0);
            replacement.requestDone(null, "replacement");
            coordinator.drain();
            assertEquals(new HashSet<>(Arrays.asList(0, 1)),
                    coordinator.acknowledged("replacement", false));

            coordinator.reportWrite(0, "replacement");
            assertTrue("The first replay cannot commit a shared session", coordinator.requests.isEmpty());
            coordinator.reportWrite(1, "replacement");
            AsyncExecuteThread.CommitRequest replay = coordinator.nextCommit();
            assertEquals("replacement", replay.getSessionId());
            replay.requestDone(null);
            coordinator.drain();
            assertEquals(new HashSet<>(Arrays.asList(0, 1)),
                    coordinator.acknowledged("replacement", true));
        }
    }

    @Test(timeout = 15000)
    public void staleRetryCannotSuppressCommitAfterResetToTheSameCheckpoint() throws Exception {
        long checkpoint = 7L;
        AsyncExecuteThread worker = new AsyncExecuteThread();
        try (StubCoordinator coordinator = startCommitCoordinator(checkpoint)) {
            coordinator.invalidateFirstCommit = true;
            worker.start();
            IOException stale =
                    submitCommit(worker, coordinator.nextCommit()).get(5, TimeUnit.SECONDS);

            worker.reset(checkpoint).get(5, TimeUnit.SECONDS);
            coordinator.reportWrite(0, "replacement", checkpoint);
            coordinator.reportWrite(1, "replacement", checkpoint);
            assertNull(submitCommit(worker, coordinator.nextCommit()).get(5, TimeUnit.SECONDS));

            assertEquals(Arrays.asList("original", "replacement"), coordinator.commitAttempts);
            assertTrue("The stale request should complete as cancelled",
                    stale instanceof AsyncExecuteThread.RequestCancelledException);
        } finally {
            worker.shutdown();
            worker.join(5000);
            assertFalse(worker.isAlive());
        }
    }

    private static CompletableFuture<IOException> submitCommit(
            AsyncExecuteThread worker, AsyncExecuteThread.CommitRequest request) {
        CompletableFuture<IOException> completion = new CompletableFuture<>();
        worker.addRequest(new AsyncExecuteThread.CommitRequest() {
            @Override
            public void execute() throws IOException {
                request.execute();
            }

            @Override
            public void requestDone(IOException error) {
                request.requestDone(error);
                completion.complete(error);
            }

            @Override
            public long getCheckpointId() {
                return request.getCheckpointId();
            }

            @Override
            public String getPartition() {
                return request.getPartition();
            }

            @Override
            public String getSessionId() {
                return request.getSessionId();
            }
        });
        return completion;
    }

    private StubCoordinator startCommitCoordinator() throws Exception {
        return startCommitCoordinator(Long.MAX_VALUE);
    }

    private StubCoordinator startCommitCoordinator(long checkpoint) throws Exception {
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("currentParallelism")) return 3;
                                    if (method.getName().equals("failJob")) {
                                        throw new AssertionError("Unexpected coordinator failure",
                                                (Throwable) args[0]);
                                    }
                                    return null;
                                });
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            coordinator.configure(new int[3]);
            coordinator.clearCompletionMarkers();
            coordinator.inputCommitted(2, checkpoint);
            coordinator.reportWrite(0, "original", checkpoint);
            coordinator.reportWrite(1, "original", checkpoint);
            return coordinator;
        } catch (Exception | AssertionError failure) {
            coordinator.close();
            throw failure;
        }
    }

    @Test(timeout = 5000)
    public void checkpointCompletionBeforeLastWriterDoesNotLoseParticipants() throws Exception {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        OperatorCoordinator.Context context =
                (OperatorCoordinator.Context)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {OperatorCoordinator.Context.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("currentParallelism")) return 3;
                                    if (method.getName().equals("failJob"))
                                        failures.add((Throwable) args[0]);
                                    return null;
                                });
        StubCoordinator coordinator = new StubCoordinator(context);
        coordinator.start();
        try {
            int[] delivered = new int[3];
            coordinator.configure(delivered);
            coordinator.clearCompletionMarkers();
            coordinator.success(0, 5);
            coordinator.notifyCheckpointComplete(5);
            coordinator.success(1, 5);
            coordinator.success(2, 5);
            coordinator.drain();
            assertArrayEquals(new int[] {1, 1, 1}, delivered);
            coordinator.success(2, 5);
            coordinator.drain();
            assertArrayEquals(
                    "duplicate success cannot resend to a task that already finished",
                    new int[] {1, 1, 1},
                    delivered);
            assertTrue(failures.toString(), failures.isEmpty());
        } finally {
            coordinator.close();
        }
    }

    private static final class StubCoordinator extends FileCachedInsertCoordinator {
        private final List<AsyncExecuteThread.ExecuteRequest> requests = new ArrayList<>();
        private final List<String> commitAttempts = new ArrayList<>();
        private final Map<Integer, List<TaskAckEvent>> acknowledgedEvents = new HashMap<>();
        private boolean failFirstCommit;
        private boolean invalidateFirstCommit;

        StubCoordinator(OperatorCoordinator.Context context) {
            super(
                    "cached-ack",
                    new Configuration().set(RETRY_DELAY_MILLIS, 1L).set(RETRY_MAX_TIMES, 2),
                    context,
                    new OdpsConf("test", "test", "http://127.0.0.1:1", "test_project"),
                    TableIdentifier.of("test_project", "default", "table"),
                    "",
                    DataSchema.newBuilder()
                            .columns(Collections.emptyList())
                            .partitionBy(Collections.emptyList())
                            .build(),
                    true,
                    false,
                    null);
        }

        @Override
        protected OdpsMetaDataProvider getTableMetaProvider() {
            return null;
        }

        @Override
        protected void initEnv() {
            set("executeThreads", new AsyncExecuteThread[0]);
            set("taskCheckpointStatus", new HashMap<Long, Set<Integer>>());
            set("taskStatus", new HashMap<>());
            set("checkpointTimes", new HashMap<>());
            set("commitRowCount", new HashMap<>());
            set("currentActiveSessions", new HashMap<>());
            pendingCompletedTaskIds = new HashSet<>();
        }

        @Override
        protected void addExecuteRequest(String partition, AsyncExecuteThread.ExecuteRequest request) {
            requests.add(request);
        }

        @Override
        protected void commitWriteSession(
                List<WriterCommitMessage> messages, String partition, String session, long rows)
                throws IOException {
            commitAttempts.add(session);
            if (invalidateFirstCommit && commitAttempts.size() == 1) {
                // The coordinator invalidates the generation before queuing the worker reset.
                attemptGeneration++;
                throw new IOException("Transient failure during reset");
            }
            if (failFirstCommit && commitAttempts.size() == 1) {
                throw new IOException("Transient capacity rejection");
            }
        }

        AsyncExecuteThread.CommitRequest nextCommit() {
            assertEquals(1, requests.size());
            return (AsyncExecuteThread.CommitRequest) requests.remove(0);
        }

        void reportWrite(int task, String session) throws Exception {
            reportWrite(task, session, Long.MAX_VALUE);
        }

        void reportWrite(int task, String session, long checkpoint) throws Exception {
            org.apache.flink.odps.sink.utils.WriterStatus status =
                    new org.apache.flink.odps.sink.utils.WriterStatus();
            status.setPartitionSpec("ds='current'");
            status.setSessionId(session);
            status.setTotalRecords(1);
            executor.submit(
                            () -> handleCommitEvent(SinkTaskEvent.builder().taskID(task)
                                    .checkpointID(checkpoint).writeSuccess(true)
                                    .writeStatus(Collections.singletonList(status)).build()),
                            "bounded write")
                    .get();
        }

        void reportEndOfInput(int task) throws Exception {
            executor.submit(
                            () -> handleEndInputEvent(SinkTaskEvent.builder().taskID(task)
                                    .checkpointID(Long.MAX_VALUE).endInput(true).build()),
                            "end input before replacement")
                    .get();
        }

        Set<Integer> acknowledged(String session, boolean committed) {
            Set<Integer> recipients = new HashSet<>();
            acknowledgedEvents.forEach((task, events) -> {
                long matching = events.stream().filter(event ->
                        session.equals(event.getSessionId()) && event.isCommitted() == committed).count();
                if (matching != 0) {
                    assertEquals(1, matching);
                    recipients.add(task);
                }
            });
            return recipients;
        }

        void addPendingSession(long checkpoint) {
            ActiveSessionInfo session = new ActiveSessionInfo(checkpoint);
            session.addCompleteTask(2);
            Map<String, ActiveSessionInfo> sessions = new HashMap<>();
            sessions.put("session", session);
            Map<String, Map<String, ActiveSessionInfo>> partitions = new HashMap<>();
            partitions.put("", sessions);
            set("currentActiveSessions", partitions);
        }

        private void set(String name, Object value) {
            try {
                Field field = FileCachedInsertCoordinator.class.getDeclaredField(name);
                field.setAccessible(true);
                field.set(this, value);
            } catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        }

        void clearCompletionMarkers() {
            completedTaskIds.clear();
            pendingCompletedTaskIds.clear();
        }

        void configure(int[] delivered) {
            completedTaskIds.add(0);
            pendingCompletedTaskIds.add(1);
            for (int id = 0; id < 3; id++) {
                final int task = id;
                gateways[id] =
                        (OperatorCoordinator.SubtaskGateway)
                                Proxy.newProxyInstance(
                                        getClass().getClassLoader(),
                                        new Class<?>[] {OperatorCoordinator.SubtaskGateway.class},
                                        (proxy, method, args) -> {
                                            if (method.getName().equals("sendEvent")) {
                                                acknowledgedEvents.computeIfAbsent(task, k -> new ArrayList<>())
                                                        .add((TaskAckEvent) args[0]);
                                                delivered[task]++;
                                                return CompletableFuture.completedFuture(
                                                        Acknowledge.get());
                                            }
                                            if (method.getName().equals("getSubtask")) return task;
                                            return null;
                                        });
            }
        }

        void success(int task, long checkpoint) throws Exception {
            executor.submit(
                            () ->
                                    handleCheckpointSuccessEvent(
                                            SinkTaskEvent.builder()
                                                    .taskID(task)
                                                    .checkpointID(checkpoint)
                                                    .checkpointSuccess(true)
                                                    .build()),
                            "checkpoint success")
                    .get();
        }

        void inputCommitted(int task, long checkpoint) throws Exception {
            executor.submit(
                            () -> handleEndInputEvent(SinkTaskEvent.builder()
                                    .taskID(task).checkpointID(checkpoint)
                                    .endInput(true).inputCommitted(true).build()),
                            "fully committed input")
                    .get();
        }

        void reportBoundedWrite(int task) throws Exception {
            WriterStatus status = new WriterStatus();
            status.setPartitionSpec("ds='current'");
            status.setSessionId("session");
            status.setTotalRecords(1);
            executor.submit(
                            () -> handleCommitEvent(SinkTaskEvent.builder()
                                    .taskID(task).checkpointID(Long.MAX_VALUE).writeSuccess(true)
                                    .writeStatus(Collections.singletonList(status)).build()),
                            "bounded write")
                    .get();
        }

        void drain() throws Exception {
            executor.submit(() -> {}, "drain").get();
        }
    }
}
