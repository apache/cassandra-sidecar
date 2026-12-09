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

package org.apache.cassandra.sidecar.job;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.datastax.driver.core.utils.UUIDs;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.apache.cassandra.sidecar.TestResourceReaper;
import org.apache.cassandra.sidecar.cluster.CassandraAdapterDelegate;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;
import org.apache.cassandra.sidecar.common.data.OperationType;
import org.apache.cassandra.sidecar.common.data.OperationalJobStatus;
import org.apache.cassandra.sidecar.common.response.NodeSettings;
import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;
import org.apache.cassandra.sidecar.concurrent.ExecutorPools;
import org.apache.cassandra.sidecar.config.OperationalJobConfiguration;
import org.apache.cassandra.sidecar.config.SidecarConfiguration;
import org.apache.cassandra.sidecar.config.yaml.OperationalJobConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.ServiceConfigurationImpl;
import org.apache.cassandra.sidecar.job.storage.OperationalJobRecord;
import org.apache.cassandra.sidecar.job.storage.StorageProvider;
import org.apache.cassandra.sidecar.job.storage.StorageProviderException;
import org.apache.cassandra.sidecar.tasks.PeriodicTaskExecutor;
import org.apache.cassandra.sidecar.tasks.ScheduleDecision;
import org.apache.cassandra.sidecar.utils.InstanceMetadataFetcher;
import org.apache.cassandra.sidecar.utils.TimeProvider;
import org.mockito.InOrder;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.apache.cassandra.sidecar.server.SidecarServerEvents.ON_CASSANDRA_CQL_READY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link StorageBackedLocalJobCoordinator}
 */
class StorageBackedLocalJobCoordinatorTest
{
    private static final UUID OPERATION_ID = UUIDs.timeBased();
    private static final UUID NODE_1 = UUID.randomUUID();
    private static final UUID NODE_2 = UUID.randomUUID();

    private Vertx vertx;
    private ExecutorPools executorPools;
    private OperationalJobCoordinator operationalJobCoordinator;
    private StorageProvider storageProvider;
    private InstanceMetadataFetcher instanceMetadataFetcher;
    private LocalJobManager localJobManager;
    private StorageBackedLocalJobCoordinator coordinator;
    private LocalJobFactory localJobFactory;
    private Map<OperationType, LocalJobFactory> localJobFactories;
    private final FakeTimeProvider timeProvider = new FakeTimeProvider();

    @BeforeEach
    void setup()
    {
        vertx = Vertx.vertx();
        executorPools = new ExecutorPools(vertx, new ServiceConfigurationImpl());
        operationalJobCoordinator = mock(OperationalJobCoordinator.class);
        storageProvider = mock(StorageProvider.class);
        instanceMetadataFetcher = mock(InstanceMetadataFetcher.class);
        localJobManager = new LocalJobManager(executorPools);
    }

    @AfterEach
    void cleanup()
    {
        TestResourceReaper.create().with(vertx).with(executorPools).close();
    }

    @Test
    void testIdleWhenNoActiveOperations()
    {
        buildCoordinator();
        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations()).thenReturn(Collections.emptyMap());

        executeAndWait();

        verify(storageProvider, never()).findJob(any());
    }

    @Test
    void testIdleWhenStorageProviderUnavailable()
    {
        buildCoordinator();
        when(storageProvider.isAvailable()).thenReturn(false);

        executeAndWait();

        verify(operationalJobCoordinator, never()).getActiveOperations();
    }

    @Test
    void testLocalNodeNotInExecutionOrder()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(UUID.randomUUID())), new HashMap<>());

        executeAndWait();

        verify(storageProvider, never()).updateNodeStatus(any(), any(), any());
    }

    @Test
    void testWaitForPredecessorsWhenEarlierGroupsNotDone()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testWaitForPredecessorsWhenEarlierGroupsNotStarted()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.CREATED));

        executeAndWait();

        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testPredecessorsCompleteAllSucceeded()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testFailedPredecessorDoesNotBlockWhenRequiresPredecessorSuccessFalse()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.FAILED));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testZeroWaitBetweenExecutionGroupsSubmitsImmediately()
    {
        localJobFactory = new TestLocalJobFactory().withWaitBetweenExecutionGroups("0s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testWaitBetweenExecutionGroupsBlocksSubmissionUntilElapsed()
    {
        localJobFactory = new TestLocalJobFactory().withWaitBetweenExecutionGroups("60s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED));

        executeAndWait();
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);

        timeProvider.advance(59, TimeUnit.SECONDS);
        executeAndWait();
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);

        timeProvider.advance(2, TimeUnit.SECONDS);
        executeAndWait();
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testWaitBetweenExecutionGroupsRunsFromFirstObservationNotOperationStart()
    {
        localJobFactory = new TestLocalJobFactory().withWaitBetweenExecutionGroups("60s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        Map<UUID, OperationalJobStatus> statuses = statuses(NODE_1, OperationalJobStatus.RUNNING);
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)), statuses);

        executeAndWait();
        timeProvider.advance(10, TimeUnit.MINUTES);
        statuses.put(NODE_1, OperationalJobStatus.SUCCEEDED);

        executeAndWait();
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);

        timeProvider.advance(61, TimeUnit.SECONDS);
        executeAndWait();
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testWaitBetweenExecutionGroupsDoesNotDelayTheFirstGroup()
    {
        localJobFactory = new TestLocalJobFactory().withWaitBetweenExecutionGroups("60s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testCrashRecoveryIsNotBlockedByTheInterGroupWait()
    {
        localJobFactory = new TestLocalJobFactory().withCanRecover().withWaitBetweenExecutionGroups("60s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED, NODE_2, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.CREATED);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testLocalNodeAlreadySucceeded()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.SUCCEEDED));

        executeAndWait();

        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testLocalNodeAlreadyFailed()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.FAILED));

        executeAndWait();

        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testMultipleLocalInstances()
    {
        buildCoordinator();
        setupMultipleNodeInstances(new UUID[]{ NODE_1, NODE_2 }, new String[]{ "127.0.0.1", "127.0.0.2" });
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testCreateJobFailureMarksNodeFailedAndContinuesToOtherInstances()
    {
        localJobFactory = failingFactoryFor(NODE_1);
        buildCoordinator();
        setupMultipleNodeInstances(new UUID[]{ NODE_1, NODE_2 }, new String[]{ "127.0.0.1", "127.0.0.2" });
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testFailedWriteAfterCreateJobFailureIsReportedAgainWithoutCreatingTheJob()
    {
        AtomicInteger createAttempts = new AtomicInteger();
        localJobFactory = (opId, nodeId, host, opType) -> {
            if (createAttempts.incrementAndGet() == 1)
            {
                throw new IllegalStateException("Cannot create job for node " + nodeId);
            }
            return new TestLocalJobFactory().createJob(opId, nodeId, host, opType);
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());
        doThrow(new StorageProviderException("Failed to update node status"))
        .when(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);

        executeAndWait();
        executeAndWait();

        assertThat(createAttempts.get()).isEqualTo(1);
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider, times(2)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
    }

    @Test
    void testArePredecessorsCompleteBlocksWhenRequiresPredecessorSuccessTrue()
    {
        buildCoordinator();
        List<List<UUID>> executionOrder = Arrays.asList(group(NODE_1), group(NODE_2));

        assertThat(coordinator.arePredecessorsComplete(NODE_2, executionOrder,
                                                       statuses(NODE_1, OperationalJobStatus.FAILED), true))
        .isFalse();
    }

    @Test
    void testArePredecessorsCompleteAllowsProgressWhenRequiresPredecessorSuccessFalse()
    {
        buildCoordinator();
        List<List<UUID>> executionOrder = Arrays.asList(group(NODE_1), group(NODE_2));

        assertThat(coordinator.arePredecessorsComplete(NODE_2, executionOrder,
                                                       statuses(NODE_1, OperationalJobStatus.FAILED), false))
        .isTrue();
    }

    @Test
    void testArePredecessorsCompleteReturnsFalseForUnknownNode()
    {
        buildCoordinator();
        List<List<UUID>> executionOrder = Collections.singletonList(group(NODE_1));

        assertThat(coordinator.arePredecessorsComplete(UUID.randomUUID(), executionOrder, new HashMap<>(), false))
        .isFalse();
    }

    @Test
    void testFailedPredecessorReportsSuccessorFailedWhenRequiresPredecessorSuccessTrue()
    {
        localJobFactory = new TestLocalJobFactory().withRequiresPredecessorSuccess();
        buildCoordinator();
        setupSingleNodeInstance(NODE_2, "127.0.0.2");
        stubActiveOperation(createJobRecord(group(NODE_1), group(NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.FAILED));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.FAILED);
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testJobSubmittedAndStatusReported()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNotNull();
    }

    @Test
    void testZeroNodeExecutionTimeoutOverrideFallsBackToDefault()
    {
        localJobFactory = new TestLocalJobFactory().withNodeExecutionTimeout("0s");
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNotNull();
        verify(storageProvider, timeout(5000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
    }

    @Test
    void testJobNotSubmittedWhenRunningStatusCannotBeWritten()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());
        doThrow(new StorageProviderException("Failed to update node status"))
        .when(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);

        executeAndWait();

        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNull();
    }

    @Test
    void testClearActiveOperationWhenAllNodesSucceeded()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED, NODE_2, OperationalJobStatus.SUCCEEDED));
        when(operationalJobCoordinator.clearActive(OperationType.DRAIN, OPERATION_ID)).thenReturn(true);

        executeAndWait();

        verify(storageProvider).updateJobStatus(eq(OPERATION_ID), eq(OperationType.DRAIN),
                                                eq(OperationalJobStatus.SUCCEEDED), any());
        verify(operationalJobCoordinator).clearActive(OperationType.DRAIN, OPERATION_ID);
    }

    @Test
    void testClearActiveOperationWhenSomeNodesFailed()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED, NODE_2, OperationalJobStatus.FAILED));
        when(operationalJobCoordinator.clearActive(OperationType.DRAIN, OPERATION_ID)).thenReturn(true);

        executeAndWait();

        verify(storageProvider).updateJobStatus(eq(OPERATION_ID), eq(OperationType.DRAIN),
                                                eq(OperationalJobStatus.FAILED), any());
        verify(operationalJobCoordinator).clearActive(OperationType.DRAIN, OPERATION_ID);
    }

    @Test
    void testRecoveryRunsWhenLocalJobFails() throws InterruptedException
    {
        CountDownLatch recovered = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                throw new RuntimeException("Exception");
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recovered.countDown();
                return Future.succeededFuture();
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider, timeout(5000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(recovered.await(5, TimeUnit.SECONDS))
            .describedAs("Recovery must run on the node's own FAILED transition")
            .isTrue();
    }

    @Test
    void testTimeoutCancelsLocalJobAndRunsRecovery() throws InterruptedException
    {
        CountDownLatch recovered = new CountDownLatch(1);
        AtomicBoolean cancelObserved = new AtomicBoolean(false);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                while (!isCancelled())
                {
                    try
                    {
                        Thread.sleep(20);
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                cancelObserved.set(true);
                throw new RuntimeException("cancelled");
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recovered.countDown();
                return Future.succeededFuture();
            }
        };
        OperationalJobConfiguration config = OperationalJobConfigurationImpl.builder()
                                                                            .nodeExecutionTimeout(SecondBoundConfiguration.parse("1s"))
                                                                            .build();
        buildCoordinator(config);
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider, timeout(5000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(recovered.await(5, TimeUnit.SECONDS))
            .describedAs("Recovery must run after the timed-out job unwinds")
            .isTrue();
        assertThat(cancelObserved.get())
            .describedAs("The running job must observe cancellation on timeout")
            .isTrue();
    }

    @Test
    void testRecoveryNotRunWhenLocalJobSucceeds()
    {
        AtomicBoolean recovered = new AtomicBoolean(false);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recovered.set(true);
                return Future.succeededFuture();
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider, timeout(5000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
        assertThat(recovered.get())
            .describedAs("Recovery must not run for a successful job")
            .isFalse();
    }

    @Test
    void testRecoveryFailureDoesNotPropagate() throws InterruptedException
    {
        CountDownLatch recoveryAttempted = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                throw new RuntimeException("Exception");
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recoveryAttempted.countDown();
                return Future.failedFuture(new RuntimeException("Reconciliation error"));
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider, timeout(5000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(recoveryAttempted.await(5, TimeUnit.SECONDS))
            .describedAs("A failing recovery future is swallowed, not propagated")
            .isTrue();
    }

    @Test
    void testFailedTerminalStatusWriteIsReportedAgainOnNextPoll()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        Map<UUID, OperationalJobStatus> statuses = new HashMap<>();
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses);
        doThrow(new StorageProviderException("Failed to update node status"))
        .when(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);

        executeAndWait();
        verify(storageProvider, timeout(1000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);

        statuses.put(NODE_1, OperationalJobStatus.RUNNING);
        doNothing().when(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
        executeAndWait();

        verify(storageProvider, times(2)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
    }

    @Test
    void testJobThatSucceedsAfterTimeoutIsReportedSucceeded()
    {
        AtomicBoolean recovered = new AtomicBoolean(false);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                awaitCancellation(this);
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recovered.set(true);
                return Future.succeededFuture();
            }
        };
        buildCoordinator(OperationalJobConfigurationImpl.builder()
                                                        .nodeExecutionTimeout(SecondBoundConfiguration.parse("1s"))
                                                        .build());
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider, timeout(3000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
        verify(storageProvider, after(500).never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(recovered.get()).isFalse();
    }

    @Test
    void testTimedOutJobStatusIsWrittenOnlyAfterItStops() throws InterruptedException
    {
        CountDownLatch cancelled = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch recovered = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                awaitCancellation(this);
                cancelled.countDown();
                Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
                throw new RuntimeException("cancelled");
            }

            @Override
            public Future<Void> onJobFailed()
            {
                recovered.countDown();
                return Future.succeededFuture();
            }
        };
        buildCoordinator(OperationalJobConfigurationImpl.builder()
                                                        .nodeExecutionTimeout(SecondBoundConfiguration.parse("1s"))
                                                        .build());
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        try
        {
            executeAndWait();
            assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            verify(storageProvider, after(500).never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
            verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
            assertThat(recovered.getCount()).isEqualTo(1);
        }
        finally
        {
            release.countDown();
        }

        verify(storageProvider, timeout(3000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(recovered.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void testPollWhileTimedOutJobIsStillRunningWritesNothing() throws InterruptedException
    {
        CountDownLatch cancelled = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger createdJobs = new AtomicInteger();
        localJobFactory = (opId, nodeId, host, opType) -> {
            createdJobs.incrementAndGet();
            return new LocalJob(opId, nodeId, host, opType)
            {
                @Override
                protected void executeInternal()
                {
                    awaitCancellation(this);
                    cancelled.countDown();
                    Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
                }
            };
        };
        buildCoordinator(OperationalJobConfigurationImpl.builder()
                                                        .nodeExecutionTimeout(SecondBoundConfiguration.parse("1s"))
                                                        .build());
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        Map<UUID, OperationalJobStatus> statuses = new HashMap<>();
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses);

        try
        {
            executeAndWait();
            assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            statuses.put(NODE_1, OperationalJobStatus.RUNNING);
            executeAndWait();

            verify(storageProvider, times(1)).updateNodeStatus(eq(OPERATION_ID), eq(NODE_1), any());
            assertThat(createdJobs.get()).isEqualTo(1);
        }
        finally
        {
            release.countDown();
        }
    }

    @Test
    void testNoStatusReportedAgainWhileLocalJobIsRunning()
    {
        CountDownLatch release = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                try
                {
                    release.await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        Map<UUID, OperationalJobStatus> statuses = new HashMap<>();
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses);

        try
        {
            executeAndWait();
            statuses.put(NODE_1, OperationalJobStatus.RUNNING);
            executeAndWait();

            verify(storageProvider, times(1)).updateNodeStatus(eq(OPERATION_ID), eq(NODE_1), any());
        }
        finally
        {
            release.countDown();
        }
    }

    @Test
    void testDoNotClearWhenNodesStillRunning()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)),
                            statuses(NODE_1, OperationalJobStatus.SUCCEEDED, NODE_2, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(operationalJobCoordinator, never()).clearActive(any(), any());
    }

    @Test
    void testCrashRecoveryCanRecover()
    {
        localJobFactory = new TestLocalJobFactory().withCanRecover();
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.CREATED);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testCrashRecoveryCannotRecoverStillRunsOnJobFailed() throws InterruptedException
    {
        CountDownLatch onJobFailedInvoked = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
            }

            @Override
            public Future<Void> onJobFailed()
            {
                onJobFailedInvoked.countDown();
                return Future.succeededFuture();
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        assertThat(onJobFailedInvoked.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void testCrashRecoveryDoesNotBlockThePollWhileOnJobFailedRuns() throws InterruptedException
    {
        CountDownLatch onJobFailedStarted = new CountDownLatch(1);
        CountDownLatch releaseOnJobFailed = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
            }

            @Override
            public Future<Void> onJobFailed()
            {
                onJobFailedStarted.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseOnJobFailed, 10, TimeUnit.SECONDS);
                return Future.succeededFuture();
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.RUNNING));

        try
        {
            assertTimeoutPreemptively(Duration.ofSeconds(5), this::executeAndWait);
            assertThat(onJobFailedStarted.await(5, TimeUnit.SECONDS)).isTrue();
        }
        finally
        {
            releaseOnJobFailed.countDown();
        }
    }

    @Test
    void testFailedWriteAfterCrashRecoveryIsReportedAgainWithoutRunningOnJobFailedAgain() throws InterruptedException
    {
        AtomicInteger onJobFailedCalls = new AtomicInteger();
        CountDownLatch firstOnJobFailed = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
            }

            @Override
            public Future<Void> onJobFailed()
            {
                onJobFailedCalls.incrementAndGet();
                firstOnJobFailed.countDown();
                return Future.succeededFuture();
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.RUNNING));
        doThrow(new StorageProviderException("Failed to update node status"))
        .when(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);

        executeAndWait();
        assertThat(firstOnJobFailed.await(5, TimeUnit.SECONDS)).isTrue();
        executeAndWait();

        assertThat(onJobFailedCalls.get()).isEqualTo(1);
        verify(storageProvider, times(2)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
    }

    @Test
    void testCrashRecoveryCannotRecoverContinuesToOtherInstancesWhenCreateJobFails()
    {
        localJobFactory = failingFactoryFor(NODE_1);
        buildCoordinator();
        setupMultipleNodeInstances(new UUID[]{ NODE_1, NODE_2 }, new String[]{ "127.0.0.1", "127.0.0.2" });
        stubActiveOperation(createJobRecord(group(NODE_1, NODE_2)), statuses(NODE_1, OperationalJobStatus.RUNNING));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testCreatedNodeIsSubmitted()
    {
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), statuses(NODE_1, OperationalJobStatus.CREATED));

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testMultipleConcurrentActiveOperations()
    {
        buildCoordinator();

        UUID drainOperationId = OPERATION_ID;
        UUID repairOperationId = UUIDs.timeBased();

        OperationalJobRecord drainJob = createJobRecord(group(NODE_1));
        OperationalJobRecord repairJob = OperationalJobRecord.builder()
                                                             .jobId(repairOperationId)
                                                             .operationType(OperationType.REPAIR)
                                                             .status(OperationalJobStatus.RUNNING)
                                                             .nodeExecutionOrder(Collections.singletonList(group(NODE_2)))
                                                             .build();

        setupMultipleNodeInstances(new UUID[]{ NODE_1, NODE_2 }, new String[]{ "127.0.0.1", "127.0.0.2" });

        Map<OperationType, UUID> activeOps = new HashMap<>();
        activeOps.put(OperationType.DRAIN, drainOperationId);
        activeOps.put(OperationType.REPAIR, repairOperationId);

        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations()).thenReturn(activeOps);
        when(storageProvider.findJob(drainOperationId)).thenReturn(drainJob);
        when(storageProvider.findJob(repairOperationId)).thenReturn(repairJob);
        when(storageProvider.getNodeStatusesForOperation(drainOperationId)).thenReturn(new HashMap<>());
        when(storageProvider.getNodeStatusesForOperation(repairOperationId)).thenReturn(new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(drainOperationId, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider).updateNodeStatus(repairOperationId, NODE_2, OperationalJobStatus.RUNNING);
    }

    @Test
    void testCompletedJobOfOperationFinalizedElsewhereIsPrunedWhileOtherOperationsAreActive()
    {
        buildCoordinator();
        UUID repairOperationId = UUIDs.timeBased();
        OperationalJobRecord drainJob = createJobRecord(group(NODE_1));
        OperationalJobRecord repairJob = OperationalJobRecord.builder()
                                                             .jobId(repairOperationId)
                                                             .operationType(OperationType.REPAIR)
                                                             .status(OperationalJobStatus.RUNNING)
                                                             .nodeExecutionOrder(Collections.singletonList(group(NODE_2)))
                                                             .build();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        Map<OperationType, UUID> bothActive = new HashMap<>();
        bothActive.put(OperationType.DRAIN, OPERATION_ID);
        bothActive.put(OperationType.REPAIR, repairOperationId);
        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations())
        .thenReturn(bothActive)
        .thenReturn(Collections.singletonMap(OperationType.REPAIR, repairOperationId));
        when(storageProvider.findJob(OPERATION_ID)).thenReturn(drainJob);
        when(storageProvider.findJob(repairOperationId)).thenReturn(repairJob);
        when(storageProvider.getNodeStatusesForOperation(OPERATION_ID)).thenReturn(new HashMap<>());
        when(storageProvider.getNodeStatusesForOperation(repairOperationId)).thenReturn(new HashMap<>());

        executeAndWait();
        verify(storageProvider, timeout(1000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNotNull();

        executeAndWait();

        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNull();
    }

    @Test
    void testRunningJobIsKeptUntilItCompletesWhenNoOperationsAreActive()
    {
        CountDownLatch release = new CountDownLatch(1);
        localJobFactory = (opId, nodeId, host, opType) -> new LocalJob(opId, nodeId, host, opType)
        {
            @Override
            protected void executeInternal()
            {
                Uninterruptibles.awaitUninterruptibly(release, 30, TimeUnit.SECONDS);
            }
        };
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        try
        {
            executeAndWait();
            when(operationalJobCoordinator.getActiveOperations()).thenReturn(Collections.emptyMap());
            executeAndWait();

            assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNotNull();
        }
        finally
        {
            release.countDown();
        }

        verify(storageProvider, timeout(1000)).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.SUCCEEDED);
        executeAndWait();

        assertThat(localJobManager.getJob(OPERATION_ID, NODE_1)).isNull();
    }

    @Test
    void testStorageErrorOnOneOperationDoesNotSkipOtherOperations()
    {
        buildCoordinator();

        UUID repairOperationId = UUIDs.timeBased();
        OperationalJobRecord drainJob = createJobRecord(group(NODE_1));
        setupSingleNodeInstance(NODE_1, "127.0.0.1");

        Map<OperationType, UUID> activeOps = new LinkedHashMap<>();
        activeOps.put(OperationType.REPAIR, repairOperationId);
        activeOps.put(OperationType.DRAIN, OPERATION_ID);

        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations()).thenReturn(activeOps);
        when(storageProvider.findJob(repairOperationId)).thenThrow(new StorageProviderException("Read timed out"));
        when(storageProvider.findJob(OPERATION_ID)).thenReturn(drainJob);
        when(storageProvider.getNodeStatusesForOperation(OPERATION_ID)).thenReturn(new HashMap<>());

        executeAndWait();

        InOrder inOrder = inOrder(storageProvider);
        inOrder.verify(storageProvider).findJob(repairOperationId);
        inOrder.verify(storageProvider).findJob(OPERATION_ID);
        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testUsesFactoryBoundForEachOperationType()
    {
        localJobFactories = new HashMap<>();
        localJobFactories.put(OperationType.DRAIN, new TestLocalJobFactory());
        localJobFactories.put(OperationType.REPAIR, failingFactoryFor(NODE_2));
        buildCoordinator();

        UUID repairOperationId = UUIDs.timeBased();
        OperationalJobRecord repairJob = OperationalJobRecord.builder()
                                                             .jobId(repairOperationId)
                                                             .operationType(OperationType.REPAIR)
                                                             .status(OperationalJobStatus.RUNNING)
                                                             .nodeExecutionOrder(Collections.singletonList(group(NODE_2)))
                                                             .build();
        setupMultipleNodeInstances(new UUID[]{ NODE_1, NODE_2 }, new String[]{ "127.0.0.1", "127.0.0.2" });

        Map<OperationType, UUID> activeOps = new HashMap<>();
        activeOps.put(OperationType.DRAIN, OPERATION_ID);
        activeOps.put(OperationType.REPAIR, repairOperationId);

        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations()).thenReturn(activeOps);
        when(storageProvider.findJob(OPERATION_ID)).thenReturn(createJobRecord(group(NODE_1)));
        when(storageProvider.findJob(repairOperationId)).thenReturn(repairJob);
        when(storageProvider.getNodeStatusesForOperation(OPERATION_ID)).thenReturn(new HashMap<>());
        when(storageProvider.getNodeStatusesForOperation(repairOperationId)).thenReturn(new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
        verify(storageProvider).updateNodeStatus(repairOperationId, NODE_2, OperationalJobStatus.FAILED);
    }

    @Test
    void testNodeMarkedFailedWhenNoFactoryBoundForOperationType()
    {
        localJobFactories = Collections.emptyMap();
        buildCoordinator();
        setupSingleNodeInstance(NODE_1, "127.0.0.1");
        stubActiveOperation(createJobRecord(group(NODE_1)), new HashMap<>());

        executeAndWait();

        verify(storageProvider).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.FAILED);
        verify(storageProvider, never()).updateNodeStatus(OPERATION_ID, NODE_1, OperationalJobStatus.RUNNING);
    }

    @Test
    void testStorageProviderExceptionHandledGracefully()
    {
        buildCoordinator();
        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations())
        .thenThrow(new RuntimeException("storage error"));

        executeAndWait();
    }

    @Test
    void testScheduleDecisionSkipsWhenStorageUnavailable()
    {
        buildCoordinator();
        when(storageProvider.isAvailable()).thenReturn(false);

        assertThat(coordinator.scheduleDecision()).isEqualTo(ScheduleDecision.SKIP);
    }

    @Test
    void testDeployDoesNotScheduleWhenCoordinationDisabled()
    {
        buildCoordinator(OperationalJobConfigurationImpl.builder().coordinationEnabled(false).build());
        PeriodicTaskExecutor executor = mock(PeriodicTaskExecutor.class);

        coordinator.deploy(vertx, executor);
        vertx.eventBus().publish(ON_CASSANDRA_CQL_READY.address(), new JsonObject());

        verify(executor, after(500).never()).schedule(any());
    }

    @Test
    void testDeploySchedulesEvenWhenStorageInitializationFails()
    {
        buildCoordinator(OperationalJobConfigurationImpl.builder().coordinationEnabled(true).build());
        doThrow(new StorageProviderException("Failed to initialize storage provider"))
        .when(storageProvider).initialize();
        PeriodicTaskExecutor executor = mock(PeriodicTaskExecutor.class);

        coordinator.deploy(vertx, executor);
        vertx.eventBus().publish(ON_CASSANDRA_CQL_READY.address(), new JsonObject());

        verify(executor, timeout(5000)).schedule(coordinator);
    }

    @Test
    void testRandomizedInitialDelay()
    {
        buildCoordinator();
        long delayMs = coordinator.delay().toMillis();
        long initialDelayMs = coordinator.initialDelay().toMillis();
        assertThat(initialDelayMs).isBetween(0L, delayMs);
    }

    private void buildCoordinator()
    {
        buildCoordinator(new OperationalJobConfigurationImpl());
    }

    private void buildCoordinator(OperationalJobConfiguration config)
    {
        SidecarConfiguration sidecarConfig = mock(SidecarConfiguration.class);
        when(sidecarConfig.operationalJobConfiguration()).thenReturn(config);
        if (localJobFactory == null)
        {
            localJobFactory = new TestLocalJobFactory();
        }
        if (localJobFactories == null)
        {
            localJobFactories = new HashMap<>();
            localJobFactories.put(OperationType.DRAIN, localJobFactory);
            localJobFactories.put(OperationType.REPAIR, localJobFactory);
        }
        coordinator = new StorageBackedLocalJobCoordinator(executorPools,
                                                           operationalJobCoordinator,
                                                           storageProvider,
                                                           instanceMetadataFetcher,
                                                           localJobManager,
                                                           sidecarConfig,
                                                           localJobFactories,
                                                           timeProvider);
    }

    static class FakeTimeProvider implements TimeProvider
    {
        private final AtomicLong nanos = new AtomicLong(0);

        @Override
        public long currentTimeMillis()
        {
            return TimeUnit.NANOSECONDS.toMillis(nanos.get());
        }

        @Override
        public long nanoTime()
        {
            return nanos.get();
        }

        void advance(long value, TimeUnit unit)
        {
            nanos.addAndGet(unit.toNanos(value));
        }
    }

    static class TestLocalJobFactory implements LocalJobFactory
    {
        private boolean canRecover;
        private boolean requiresPredecessorSuccess;
        private SecondBoundConfiguration waitBetweenExecutionGroups;
        private SecondBoundConfiguration nodeExecutionTimeout;

        TestLocalJobFactory withCanRecover()
        {
            canRecover = true;
            return this;
        }

        TestLocalJobFactory withRequiresPredecessorSuccess()
        {
            requiresPredecessorSuccess = true;
            return this;
        }

        TestLocalJobFactory withWaitBetweenExecutionGroups(String wait)
        {
            waitBetweenExecutionGroups = SecondBoundConfiguration.parse(wait);
            return this;
        }

        TestLocalJobFactory withNodeExecutionTimeout(String timeout)
        {
            nodeExecutionTimeout = SecondBoundConfiguration.parse(timeout);
            return this;
        }

        @Override
        public LocalJob createJob(UUID opId, UUID nodeId, String host, OperationType opType)
        {
            return new LocalJob(opId, nodeId, host, opType)
            {
                @Override
                protected void executeInternal()
                {
                }
            };
        }

        @Override
        public boolean canRecover()
        {
            return canRecover;
        }

        @Override
        public boolean requiresPredecessorSuccess()
        {
            return requiresPredecessorSuccess;
        }

        @Override
        public SecondBoundConfiguration waitBetweenExecutionGroups(Map<String, String> operationMetadata)
        {
            return waitBetweenExecutionGroups;
        }

        @Override
        public SecondBoundConfiguration nodeExecutionTimeout()
        {
            return nodeExecutionTimeout;
        }
    }

    private static LocalJobFactory failingFactoryFor(UUID failingNodeId)
    {
        return (opId, nodeId, host, opType) -> {
            if (nodeId.equals(failingNodeId))
            {
                throw new IllegalStateException("Cannot create job for node " + nodeId);
            }
            return new TestLocalJobFactory().createJob(opId, nodeId, host, opType);
        };
    }

    private static void awaitCancellation(LocalJob job)
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!job.isCancelled() && System.nanoTime() < deadline)
        {
            Uninterruptibles.sleepUninterruptibly(20, TimeUnit.MILLISECONDS);
        }
    }

    private static List<UUID> group(UUID... nodeIds)
    {
        return Arrays.asList(nodeIds);
    }

    @SafeVarargs
    private static OperationalJobRecord createJobRecord(List<UUID>... groups)
    {
        return OperationalJobRecord.builder()
                                   .jobId(OPERATION_ID)
                                   .operationType(OperationType.DRAIN)
                                   .status(OperationalJobStatus.RUNNING)
                                   .nodeExecutionOrder(Arrays.asList(groups))
                                   .build();
    }

    private static Map<UUID, OperationalJobStatus> statuses(UUID nodeId, OperationalJobStatus status)
    {
        Map<UUID, OperationalJobStatus> statuses = new HashMap<>();
        statuses.put(nodeId, status);
        return statuses;
    }

    private static Map<UUID, OperationalJobStatus> statuses(UUID nodeId1, OperationalJobStatus status1,
                                                            UUID nodeId2, OperationalJobStatus status2)
    {
        Map<UUID, OperationalJobStatus> statuses = statuses(nodeId1, status1);
        statuses.put(nodeId2, status2);
        return statuses;
    }

    private void stubActiveOperation(OperationalJobRecord jobRecord, Map<UUID, OperationalJobStatus> nodeStatuses)
    {
        when(storageProvider.isAvailable()).thenReturn(true);
        when(operationalJobCoordinator.getActiveOperations())
        .thenReturn(Collections.singletonMap(jobRecord.operationType(), jobRecord.jobId()));
        when(storageProvider.findJob(jobRecord.jobId())).thenReturn(jobRecord);
        when(storageProvider.getNodeStatusesForOperation(jobRecord.jobId())).thenReturn(nodeStatuses);
    }

    private void setupSingleNodeInstance(UUID nodeId, String host)
    {
        setupMultipleNodeInstances(new UUID[]{ nodeId }, new String[]{ host });
    }

    private void setupMultipleNodeInstances(UUID[] nodeIds, String[] hosts)
    {
        List<InstanceMetadata> instances = new ArrayList<>();
        for (int i = 0; i < nodeIds.length; i++)
        {
            InstanceMetadata instance = mock(InstanceMetadata.class);
            CassandraAdapterDelegate delegate = mock(CassandraAdapterDelegate.class);
            NodeSettings nodeSettings = NodeSettings.builder().hostId(nodeIds[i]).build();

            when(instance.host()).thenReturn(hosts[i]);
            when(instance.delegate()).thenReturn(delegate);
            when(delegate.nodeSettings()).thenReturn(nodeSettings);
            instances.add(instance);
        }
        when(instanceMetadataFetcher.allLocalInstances()).thenReturn(instances);
    }

    private void executeAndWait()
    {
        CountDownLatch latch = new CountDownLatch(1);
        Promise<Void> promise = Promise.promise();
        promise.future().onComplete(ar -> latch.countDown());
        coordinator.execute(promise);
        try
        {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        }
        catch (InterruptedException e)
        {
            throw new RuntimeException(e);
        }
    }
}
