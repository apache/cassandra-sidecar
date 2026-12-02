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

import java.rmi.UnmarshalException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.datastax.driver.core.utils.UUIDs;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.cassandra.sidecar.common.data.OperationType;
import org.apache.cassandra.sidecar.common.data.OperationalJobStatus;
import org.apache.cassandra.sidecar.common.server.StorageOperations;
import org.apache.cassandra.sidecar.concurrent.ExecutorPools;
import org.apache.cassandra.sidecar.config.yaml.ServiceConfigurationImpl;
import org.apache.cassandra.sidecar.job.storage.OperationalJobRecord;

import static org.apache.cassandra.testing.utils.AssertionUtils.loopAssert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link UpgradeSSTablesJob}
 */
class UpgradeSSTablesJobTest
{
    private static final String OPERATION = "upgradesstables";
    private Vertx vertx;
    private ExecutorPools executorPools;
    private StorageOperations mockStorageOperations;
    private UUID jobId;
    private UUID nodeId;

    @BeforeEach
    void setUp()
    {
        vertx = Vertx.vertx();
        executorPools = new ExecutorPools(vertx, new ServiceConfigurationImpl());
        mockStorageOperations = mock(StorageOperations.class);
        jobId = UUIDs.timeBased();
        nodeId = UUID.randomUUID();
    }

    @AfterEach
    void tearDown() throws Exception
    {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private Promise<Void> executeAndAwait(UpgradeSSTablesJob job)
    {
        Promise<Void> promise = Promise.promise();
        job.execute(promise);
        loopAssert(10, () -> assertThat(promise.future().isComplete()).isTrue());
        return promise;
    }

    private UpgradeSSTablesJob job(List<String> keyspaces, List<String> tables, int jobs, boolean includeAllSSTables)
    {
        return job(nodeId, keyspaces, tables, jobs, includeAllSSTables);
    }

    private UpgradeSSTablesJob job(UUID node, List<String> keyspaces, List<String> tables, int jobs,
                                   boolean includeAllSSTables)
    {
        return new UpgradeSSTablesJob(jobId, node, mockStorageOperations, executorPools.internal(), keyspaces, tables, jobs,
                                      includeAllSSTables, null, 0);
    }

    @Test
    void testJobNameAndType()
    {
        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        assertThat(job.name()).isEqualTo(OPERATION);
        assertThat(job.jobId()).isEqualTo(jobId);
        assertThat(job.operationType()).isEqualTo(OperationType.UPGRADESSTABLES);
        assertThat(OperationalJobRecord.fromOperationalJob(job).name()).isEqualTo(job.name());
    }

    @Test
    void testHasConflictWhenNoSameOpJobs()
    {
        assertThat(job(List.of("ks"), null, 2, false).hasConflict(Collections.emptyList())).isFalse();
    }

    @Test
    void testHasConflictWhenSameOpJobExists()
    {
        UpgradeSSTablesJob existing = job(List.of("ks"), null, 2, false);
        assertThat(job(List.of("ks"), null, 2, false).hasConflict(List.of(existing))).isTrue();
    }

    @Test
    void testNoConflictWithJobOnDifferentNode()
    {
        UpgradeSSTablesJob otherNode = job(UUID.randomUUID(), List.of("ks"), null, 2, false);
        assertThat(job(List.of("ks"), null, 2, false).hasConflict(List.of(otherNode))).isFalse();
    }

    @Test
    void testConflictFoundAmongJobsOnOtherNodes()
    {
        UpgradeSSTablesJob otherNode = job(UUID.randomUUID(), List.of("ks"), null, 2, false);
        UpgradeSSTablesJob sameNode = job(List.of("ks"), null, 2, false);
        assertThat(job(List.of("ks"), null, 2, false).hasConflict(List.of(otherNode, sameNode))).isTrue();
    }

    @Test
    void testExecuteSuccessSingleKeyspace() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(0);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations).upgradeSSTables("ks", false, null, 2, null);
        assertThat(promise.future().succeeded()).isTrue();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.SUCCEEDED);
    }

    @Test
    void testExecuteAllKeyspacesSequentially() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(0);

        UpgradeSSTablesJob job = job(Arrays.asList("ks1", "ks2"), null, 0, true);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations).upgradeSSTables("ks1", true, null, 0, null);
        verify(mockStorageOperations).upgradeSSTables("ks2", true, null, 0, null);
        assertThat(promise.future().succeeded()).isTrue();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.SUCCEEDED);
    }

    @Test
    void testNonZeroStatusFailsJob() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(1);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        assertThat(promise.future().failed()).isTrue();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.FAILED);
    }

    @Test
    void testExceptionFailsJob() throws Exception
    {
        RuntimeException boom = new RuntimeException("boom");
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenThrow(boom);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        assertThat(promise.future().failed()).isTrue();
        assertThat(promise.future().cause()).isSameAs(boom);
        assertThat(job.status()).isEqualTo(OperationalJobStatus.FAILED);
    }

    @Test
    void testMaxSSTableTimestampPassedToStorageOperations() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(0);

        UpgradeSSTablesJob job = new UpgradeSSTablesJob(jobId, nodeId, mockStorageOperations, executorPools.internal(),
                                                        List.of("ks"), null, 2, false, 1700000000000L, 0);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations).upgradeSSTables("ks", false, 1700000000000L, 2, null);
        assertThat(promise.future().succeeded()).isTrue();
    }

    @Test
    void testRetrySucceedsAfterCompactionInterrupted() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any()))
        .thenThrow(compactionInterrupted())
        .thenReturn(0);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations, times(2)).upgradeSSTables("ks", false, null, 2, null);
        assertThat(promise.future().succeeded()).isTrue();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.SUCCEEDED);
    }

    @Test
    void testRetryGivesUpAfterFiveAttempts() throws Exception
    {
        UnmarshalException interrupted = compactionInterrupted();
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenThrow(interrupted);

        UpgradeSSTablesJob job = job(Arrays.asList("ks1", "ks2"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations, times(5)).upgradeSSTables("ks1", false, null, 2, null);
        verify(mockStorageOperations, never()).upgradeSSTables(eq("ks2"), anyBoolean(), any(), anyInt(), any());
        assertThat(promise.future().failed()).isTrue();
        assertThat(promise.future().cause()).isSameAs(interrupted);
        assertThat(job.status()).isEqualTo(OperationalJobStatus.FAILED);
    }

    @Test
    void testOtherFailuresAreNotRetried() throws Exception
    {
        UnmarshalException otherClass = new UnmarshalException("Error unmarshaling return",
                                                               new ClassNotFoundException("org.apache.cassandra.SomeOtherException"));
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenThrow(otherClass);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations, times(1)).upgradeSSTables("ks", false, null, 2, null);
        assertThat(promise.future().cause()).isSameAs(otherClass);
        assertThat(job.status()).isEqualTo(OperationalJobStatus.FAILED);
    }

    @Test
    void testNonZeroStatusIsNotRetried() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(2);

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        verify(mockStorageOperations, times(1)).upgradeSSTables("ks", false, null, 2, null);
        assertThat(promise.future().failed()).isTrue();
    }

    @Test
    void testFailFastAcrossKeyspaces() throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(eq("ks1"), anyBoolean(), any(), anyInt(), any())).thenReturn(1);

        UpgradeSSTablesJob job = job(Arrays.asList("ks1", "ks2"), null, 2, false);
        Promise<Void> promise = executeAndAwait(job);

        assertThat(promise.future().failed()).isTrue();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.FAILED);
        verify(mockStorageOperations).upgradeSSTables(eq("ks1"), anyBoolean(), any(), anyInt(), any());
        verify(mockStorageOperations, never()).upgradeSSTables(eq("ks2"), anyBoolean(), any(), anyInt(), any());
    }

    @Test
    void testExecuteReturnsBeforeJmxCallCompletes() throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenAnswer(invocation -> {
            release.await(10, TimeUnit.SECONDS);
            return 0;
        });

        UpgradeSSTablesJob job = job(List.of("ks"), null, 2, false);
        Promise<Void> promise = Promise.promise();
        job.execute(promise);

        assertThat(promise.future().isComplete()).isFalse();
        assertThat(job.status()).isEqualTo(OperationalJobStatus.RUNNING);
        release.countDown();
        loopAssert(10, () -> assertThat(promise.future().succeeded()).isTrue());
        assertThat(job.status()).isEqualTo(OperationalJobStatus.SUCCEEDED);
    }

    private static UnmarshalException compactionInterrupted()
    {
        ClassNotFoundException cause = new ClassNotFoundException("org.apache.cassandra.db.compaction.CompactionInterruptedException "
                                                                  + "(no security manager: RMI class loader disabled)");
        return new UnmarshalException("Error unmarshaling return", cause);
    }
}
