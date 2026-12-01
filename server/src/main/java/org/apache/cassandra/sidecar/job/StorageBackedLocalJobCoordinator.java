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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;
import org.apache.cassandra.sidecar.common.data.OperationType;
import org.apache.cassandra.sidecar.common.data.OperationalJobStatus;
import org.apache.cassandra.sidecar.common.response.NodeSettings;
import org.apache.cassandra.sidecar.common.server.utils.DurationSpec;
import org.apache.cassandra.sidecar.common.server.utils.SecondBoundConfiguration;
import org.apache.cassandra.sidecar.concurrent.ExecutorPools;
import org.apache.cassandra.sidecar.config.OperationalJobConfiguration;
import org.apache.cassandra.sidecar.config.SidecarConfiguration;
import org.apache.cassandra.sidecar.job.storage.OperationalJobRecord;
import org.apache.cassandra.sidecar.job.storage.StorageProvider;
import org.apache.cassandra.sidecar.tasks.PeriodicTask;
import org.apache.cassandra.sidecar.tasks.PeriodicTaskExecutor;
import org.apache.cassandra.sidecar.tasks.ScheduleDecision;
import org.apache.cassandra.sidecar.utils.EventBusUtils;
import org.apache.cassandra.sidecar.utils.InstanceMetadataFetcher;
import org.apache.cassandra.sidecar.utils.TimeProvider;
import org.jetbrains.annotations.Nullable;

import static org.apache.cassandra.sidecar.server.SidecarServerEvents.ON_CASSANDRA_CQL_READY;

/**
 * Polls for active cluster-wide operations and coordinates local job execution.
 * Implements {@link PeriodicTask} for scheduled polling and {@link LocalJobCoordinator}
 * for predecessor checking, status reporting, and job completion detection.
 */
@Singleton
public class StorageBackedLocalJobCoordinator implements LocalJobCoordinator, PeriodicTask
{
    private static final Logger LOGGER = LoggerFactory.getLogger(StorageBackedLocalJobCoordinator.class);
    private static final int MAX_NODE_STATUS_RETRIES = 10;
    private static final long NODE_STATUS_RETRY_DELAY_MS = 5000;
    private static final LocalJobFactory UNSUPPORTED_OPERATION_FACTORY = (operationId, nodeId, host, operationType) -> {
        throw new IllegalStateException("No LocalJobFactory for operation type " + operationType);
    };

    private final OperationalJobCoordinator operationalJobCoordinator;
    private final StorageProvider storageProvider;
    private final InstanceMetadataFetcher instanceMetadataFetcher;
    private final LocalJobManager localJobManager;
    private final OperationalJobConfiguration config;
    private final Map<OperationType, LocalJobFactory> localJobFactories;
    private final long defaultNodeExecutionTimeoutMs;

    // When this Sidecar first saw a group's predecessors all reach a terminal state, keyed by operation and group.
    private final Map<GroupKey, Long> predecessorsCompletedAtNanos = new ConcurrentHashMap<>();
    private final Map<NodeKey, OperationalJobStatus> decidedTerminalStatuses = new ConcurrentHashMap<>();
    private final Set<NodeKey> timedOutNodes = ConcurrentHashMap.newKeySet();
    private final DurationSpec randomizedInitialDelay;
    private final ExecutorPools executorPools;
    private final TimeProvider timeProvider;

    @Inject
    public StorageBackedLocalJobCoordinator(ExecutorPools executorPools,
                                            OperationalJobCoordinator operationalJobCoordinator,
                                            StorageProvider storageProvider,
                                            InstanceMetadataFetcher instanceMetadataFetcher,
                                            LocalJobManager localJobManager,
                                            SidecarConfiguration configuration,
                                            Map<OperationType, LocalJobFactory> localJobFactories,
                                            TimeProvider timeProvider)
    {
        this.executorPools = executorPools;
        this.timeProvider = timeProvider;
        this.operationalJobCoordinator = operationalJobCoordinator;
        this.storageProvider = storageProvider;
        this.instanceMetadataFetcher = instanceMetadataFetcher;
        this.localJobManager = localJobManager;
        this.config = configuration.operationalJobConfiguration();
        this.localJobFactories = localJobFactories;
        this.defaultNodeExecutionTimeoutMs = config.nodeExecutionTimeout().toMillis();

        long delaySeconds = config.localJobCoordinationDelay().toSeconds();
        long randomSeconds = ThreadLocalRandom.current().nextLong(delaySeconds + 1);
        this.randomizedInitialDelay = SecondBoundConfiguration.parse(Math.max(1, randomSeconds) + "s");
    }

    private LocalJobFactory factoryFor(OperationType operationType)
    {
        return localJobFactories.getOrDefault(operationType, UNSUPPORTED_OPERATION_FACTORY);
    }

    @Override
    public void deploy(Vertx vertx, PeriodicTaskExecutor executor)
    {
        if (!config.coordinationEnabled())
        {
            LOGGER.info("Operational job coordination is disabled. Skipping deployment of StorageBackedLocalJobCoordinator.");
            return;
        }
        EventBusUtils.onceLocalConsumer(vertx.eventBus(), ON_CASSANDRA_CQL_READY.address(),
                                        ignored -> executor.schedule(this));
    }

    @Override
    public DurationSpec delay()
    {
        return config.localJobCoordinationDelay();
    }

    @Override
    public DurationSpec initialDelay()
    {
        return randomizedInitialDelay;
    }

    @Override
    public ScheduleDecision scheduleDecision()
    {
        return storageProvider.isAvailable() ? ScheduleDecision.EXECUTE : ScheduleDecision.SKIP;
    }

    @Override
    public void execute(Promise<Void> promise)
    {
        try
        {
            if (!storageProvider.isAvailable())
            {
                LOGGER.warn("Storage provider unavailable - skipping local job coordination poll");
                promise.complete();
                return;
            }

            Map<OperationType, UUID> activeOps = operationalJobCoordinator.getActiveOperations();
            pruneInactiveOperationState(new HashSet<>(activeOps.values()));
            if (activeOps.isEmpty())
            {
                promise.complete();
                return;
            }

            for (Map.Entry<OperationType, UUID> entry : activeOps.entrySet())
            {
                try
                {
                    coordinateOperation(entry.getKey(), entry.getValue());
                }
                catch (Exception e)
                {
                    LOGGER.error("Error coordinating local jobs for operation. operationType={} operationId={}",
                                 entry.getKey(), entry.getValue(), e);
                }
            }

            promise.complete();
        }
        catch (Exception e)
        {
            LOGGER.error("Error during local job coordination poll", e);
            promise.complete();
        }
    }

    private void coordinateOperation(OperationType operationType, UUID operationId)
    {
        OperationalJobRecord jobRecord = storageProvider.findJob(operationId);
        if (jobRecord == null)
        {
            LOGGER.warn("No job record found for active operation. The record may not be saved yet, or saving it "
                        + "failed. If this repeats on later polls, the coordinator cannot finish the operation or "
                        + "release its lock. operationType={} operationId={}", operationType, operationId);
            return;
        }

        List<List<UUID>> nodeExecutionOrder = jobRecord.nodeExecutionOrder();
        if (nodeExecutionOrder == null || nodeExecutionOrder.isEmpty())
        {
            return;
        }

        // nodeStatuses is a snapshot from storage. Local mutations, such as during crash recovery,
        // may make it partially stale, but this approach is conservative. Finalization requires all
        // nodes to be terminal, so stale CREATED entries can only delay finalization.
        Map<UUID, OperationalJobStatus> nodeStatuses = storageProvider.getNodeStatusesForOperation(operationId);

        trySubmitJobsForLocalInstances(operationId, operationType, jobRecord, nodeExecutionOrder, nodeStatuses);

        checkAndFinalizeJobIfComplete(operationId, operationType, jobRecord, nodeStatuses);
    }

    private void trySubmitJobsForLocalInstances(UUID operationId,
                                                 OperationType operationType,
                                                 OperationalJobRecord jobRecord,
                                                 List<List<UUID>> nodeExecutionOrder,
                                                 Map<UUID, OperationalJobStatus> nodeStatuses)
    {
        for (InstanceMetadata instance : instanceMetadataFetcher.allLocalInstances())
        {
            UUID hostId;
            String host;
            try
            {
                NodeSettings nodeSettings = instance.delegate().nodeSettings();
                hostId = nodeSettings.hostId();
                host = instance.host();
            }
            catch (Exception e)
            {
                LOGGER.debug("Skipping instance {} — delegate unavailable", instance.host(), e);
                continue;
            }

            int groupIndex = findGroupIndex(hostId, nodeExecutionOrder);
            if (groupIndex < 0)
            {
                continue;
            }

            OperationalJobStatus currentStatus = nodeStatuses.get(hostId);

            if (currentStatus == OperationalJobStatus.SUCCEEDED || currentStatus == OperationalJobStatus.FAILED)
            {
                continue;
            }

            OperationalJobStatus decidedStatus = decidedTerminalStatuses.get(new NodeKey(operationId, hostId));
            if (decidedStatus != null)
            {
                reportDecidedTerminalStatusAgain(operationId, hostId, decidedStatus);
                continue;
            }

            // If the job is RUNNING but we don't have a local handle, Sidecar might have crashed
            if (currentStatus == OperationalJobStatus.RUNNING && localJobManager.getJob(operationId, hostId) == null)
            {
                handleCrashRecovery(operationId, operationType, hostId, host, nodeExecutionOrder, nodeStatuses,
                                    jobRecord.operationMetadata());
                continue;
            }

            if (localJobManager.getJob(operationId, hostId) != null)
            {
                warnIfTimedOutJobStillRunning(operationId, hostId);
                continue;
            }

            boolean requiresPredecessorSuccess = factoryFor(operationType).requiresPredecessorSuccess();
            if (!arePredecessorsComplete(hostId, nodeExecutionOrder, nodeStatuses, requiresPredecessorSuccess))
            {
                if (requiresPredecessorSuccess && hasFailedPredecessor(hostId, nodeExecutionOrder, nodeStatuses))
                {
                    LOGGER.warn("Predecessor failed and operation requires predecessor success — marking node {} " +
                                "as FAILED. operationId={}", hostId, operationId);
                    decideFailed(operationId, hostId);
                }
                // Else, a predecessor is still running, so wait for the next poll
                continue;
            }

            if (!isGroupSettleElapsed(operationId, operationType, groupIndex, jobRecord.operationMetadata()))
            {
                continue;
            }

            submitLocalJob(operationId, operationType, hostId, host, jobRecord.operationMetadata());
        }
    }

    /**
     * Whether the settle window before execution group {@code groupIndex} has elapsed, so the nodes in the
     * previous group have time to become ready before the next group starts.
     *
     * <p>The window starts when this Sidecar first observes that the previous group is complete, because the
     * actual completion time is not recorded. Observation always comes after completion, so the real wait is
     * never shorter than the configured wait.</p>
     *
     * <p>After a Sidecar restart, nodes in one group can start at different times. {@link #handleCrashRecovery}
     * resubmits a {@code RUNNING} node without this check, because that node passed the check before the Sidecar
     * restart. A {@code CREATED} node in the same group waits a new full window. This is safe, because running
     * the nodes of a group one after another is more conservative than running them together.</p>
     *
     * @return {@code true} if the next group may start, {@code false} to re-check on a later poll
     */
    private boolean isGroupSettleElapsed(UUID operationId, OperationType operationType, int groupIndex,
                                         Map<String, String> operationMetadata)
    {
        if (groupIndex == 0)
        {
            return true;
        }

        SecondBoundConfiguration wait = factoryFor(operationType).waitBetweenExecutionGroups(operationMetadata);
        if (wait == null || wait.toMillis() <= 0)
        {
            return true;
        }

        long nowNanos = timeProvider.nanoTime();
        long observedAtNanos = predecessorsCompletedAtNanos.computeIfAbsent(new GroupKey(operationId, groupIndex),
                                                                           key -> nowNanos);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(nowNanos - observedAtNanos);
        if (elapsedMs >= wait.toMillis())
        {
            return true;
        }

        long remainingSeconds = (long) Math.ceil((wait.toMillis() - elapsedMs) / 1000.0);
        LOGGER.info("Waiting {}s more before starting execution group {} — {}s of the {}s settle window has "
                    + "elapsed. operationId={}", remainingSeconds, groupIndex,
                    TimeUnit.MILLISECONDS.toSeconds(elapsedMs), wait.toSeconds(), operationId);
        return false;
    }

    private void handleCrashRecovery(UUID operationId, OperationType operationType,
                                      UUID hostId, String host,
                                      List<List<UUID>> nodeExecutionOrder,
                                      Map<UUID, OperationalJobStatus> nodeStatuses,
                                      Map<String, String> operationMetadata)
    {
        if (factoryFor(operationType).canRecover())
        {
            LOGGER.info("Node {} can recover — resetting to CREATED and resubmitting. operationId={}",
                         hostId, operationId);
            reportNonTerminalNodeStatus(operationId, hostId, OperationalJobStatus.CREATED);
            nodeStatuses.put(hostId, OperationalJobStatus.CREATED);
            submitLocalJob(operationId, operationType, hostId, host, operationMetadata);
        }
        else
        {
            LOGGER.warn("Node {} cannot recover from RUNNING state — marking as FAILED. operationId={}",
                         hostId, operationId);
            decideFailed(operationId, hostId);
            LocalJob job = tryCreateJob(operationId, operationType, hostId, host, operationMetadata);
            if (job != null)
            {
                recoverFailedNode(job, operationId, hostId);
            }
        }
    }

    private void submitLocalJob(UUID operationId, OperationType operationType, UUID hostId, String host,
                                Map<String, String> operationMetadata)
    {
        LocalJob localJob = tryCreateJob(operationId, operationType, hostId, host, operationMetadata);
        if (localJob == null)
        {
            decideFailed(operationId, hostId);
            return;
        }
        if (!reportNonTerminalNodeStatus(operationId, hostId, OperationalJobStatus.RUNNING))
        {
            return;
        }

        // Bound every RUNNING node. On timeout the job is only cancelled, because cancel() does not stop a running
        // job. The terminal status is the job's own outcome, written when the job stops, so other Sidecars do not
        // treat the node as done while its job still runs.
        // Failing jobs when Sidecar is permanently down will be handled by (https://issues.apache.org/jira/browse/CASSSIDECAR-485).
        NodeKey nodeKey = new NodeKey(operationId, hostId);
        AtomicBoolean stoppedOrTimedOut = new AtomicBoolean(false);
        long timeoutMs = resolveNodeExecutionTimeoutMs(operationType);
        long timerId = executorPools.internal().setTimer(timeoutMs, id -> {
            timedOutNodes.add(nodeKey);
            if (!stoppedOrTimedOut.compareAndSet(false, true))
            {
                timedOutNodes.remove(nodeKey);
                return;
            }
            LOGGER.warn("Node {} exceeded execution timeout of {}ms — cancelling the job. Its status is written "
                        + "when the job stops. operationId={}", hostId, timeoutMs, operationId);
            localJob.cancel();
        });

        localJobManager.submitJob(localJob).onComplete(ar -> executorPools.internal().runBlocking(() -> {
            executorPools.internal().cancelTimer(timerId);
            stoppedOrTimedOut.set(true);
            timedOutNodes.remove(nodeKey);
            boolean failed = ar.failed();
            OperationalJobStatus terminalStatus = failed ? OperationalJobStatus.FAILED : OperationalJobStatus.SUCCEEDED;
            decidedTerminalStatuses.put(nodeKey, terminalStatus);
            reportTerminalNodeStatusWithRetry(operationId, hostId, terminalStatus, 1);
            if (failed)
            {
                LOGGER.error("Local job failed for node {}. operationId={}", hostId, operationId, ar.cause());
                recoverFailedNode(localJob, operationId, hostId);
            }
        }));
    }

    private void warnIfTimedOutJobStillRunning(UUID operationId, UUID hostId)
    {
        if (timedOutNodes.contains(new NodeKey(operationId, hostId)))
        {
            LOGGER.warn("Node {} exceeded its execution timeout. Cancellation was requested, but its job is still "
                        + "running. The coordinator cannot finish the operation or release its lock until the job "
                        + "stops. operationId={}", hostId, operationId);
        }
    }

    private void decideFailed(UUID operationId, UUID hostId)
    {
        decidedTerminalStatuses.put(new NodeKey(operationId, hostId), OperationalJobStatus.FAILED);
        reportTerminalNodeStatusWithRetry(operationId, hostId, OperationalJobStatus.FAILED, 1);
    }

    private void reportDecidedTerminalStatusAgain(UUID operationId, UUID hostId, OperationalJobStatus decided)
    {
        LOGGER.warn("Node {} is decided as {}, but storage does not show a terminal status. Reporting it again. "
                    + "operationId={}", hostId, decided, operationId);
        try
        {
            reportNodeStatus(operationId, hostId, decided);
        }
        catch (Exception e)
        {
            LOGGER.error("Failed to report status {} for node {} again. operationId={}", decided, hostId, operationId, e);
        }
    }

    @Nullable
    private LocalJob tryCreateJob(UUID operationId, OperationType operationType, UUID hostId, String host,
                                  Map<String, String> operationMetadata)
    {
        try
        {
            return factoryFor(operationType).createJob(operationId, hostId, host, operationType, operationMetadata);
        }
        catch (Exception e)
        {
            LOGGER.error("Failed to create local job for node {}. operationId={}", hostId, operationId, e);
            return null;
        }
    }

    /**
     * Runs the job's own recovery on its FAILED transition. Invoked only after the job has stopped. Failures
     * are logged but ignored so recovery can never stall the poll loop.
     */
    private void recoverFailedNode(LocalJob localJob, UUID operationId, UUID hostId)
    {
        executorPools.internal()
                     .executeBlocking(localJob::onJobFailed, false)
                     .compose(Function.identity())
                     .onFailure(e -> LOGGER.error("onJobFailed recovery failed for node {}. operationId={}",
                                                  hostId, operationId, e));
    }

    private long resolveNodeExecutionTimeoutMs(OperationType operationType)
    {
        SecondBoundConfiguration override = factoryFor(operationType).nodeExecutionTimeout();
        return override != null && override.toMillis() > 0 ? override.toMillis() : defaultNodeExecutionTimeoutMs;
    }

    /**
     * Reports a terminal node status, retrying with backoff on failure.
     */
    private void reportTerminalNodeStatusWithRetry(UUID operationId, UUID nodeId,
                                                   OperationalJobStatus status, int attempt)
    {
        try
        {
            reportNodeStatus(operationId, nodeId, status);
        }
        catch (Exception e)
        {
            LOGGER.warn("Failed to report status {} for node {} (attempt {}/{}). operationId={}",
                        status, nodeId, attempt, MAX_NODE_STATUS_RETRIES, operationId, e);
            if (attempt < MAX_NODE_STATUS_RETRIES)
            {
                executorPools.internal().setTimer(NODE_STATUS_RETRY_DELAY_MS * attempt,
                                                  id -> reportTerminalNodeStatusWithRetry(operationId, nodeId, status,
                                                                                          attempt + 1));
            }
            else
            {
                LOGGER.error("Exhausted retries reporting status {} for node {}. operationId={}. " +
                             "Manual intervention may be required.", status, nodeId, operationId);
            }
        }
    }

    @Override
    public boolean arePredecessorsComplete(UUID nodeId,
                                            List<List<UUID>> nodeExecutionOrder,
                                            Map<UUID, OperationalJobStatus> nodeStatuses,
                                            boolean requiresPredecessorSuccess)
    {
        int nodeGroupIndex = findGroupIndex(nodeId, nodeExecutionOrder);
        if (nodeGroupIndex < 0)
        {
            LOGGER.error("Node {} not found in execution order — cannot determine predecessor status", nodeId);
            return false;
        }
        if (nodeGroupIndex == 0)
        {
            return true;
        }
        // Only need to check the immediate predecessor group. A node executes only after that group is terminal,
        // so every earlier group has already finished. A node failed by cascade makes the groups after it fail by
        // cascade too, so they never execute.
        for (UUID predecessorId : nodeExecutionOrder.get(nodeGroupIndex - 1))
        {
            OperationalJobStatus status = nodeStatuses.get(predecessorId);
            if (status == null)
            {
                LOGGER.error("Predecessor node {} has null status — expected a status entry", predecessorId);
                return false;
            }
            if (status == OperationalJobStatus.CREATED || status == OperationalJobStatus.RUNNING)
            {
                return false;
            }
            if (status == OperationalJobStatus.FAILED && requiresPredecessorSuccess)
            {
                return false;
            }
        }
        return true;
    }

    @Override
    public void reportNodeStatus(UUID operationId, UUID nodeId, OperationalJobStatus status)
    {
        storageProvider.updateNodeStatus(operationId, nodeId, status);
    }

    @Override
    public void checkAndFinalizeJobIfComplete(UUID operationId,
                                               OperationType operationType,
                                               OperationalJobRecord jobRecord,
                                               Map<UUID, OperationalJobStatus> nodeStatuses)
    {
        List<List<UUID>> nodeExecutionOrder = jobRecord.nodeExecutionOrder();
        if (nodeExecutionOrder == null)
        {
            return;
        }

        boolean anyFailed = nodeStatuses.containsValue(OperationalJobStatus.FAILED);
        boolean allTerminal = true;

        for (List<UUID> group : nodeExecutionOrder)
        {
            for (UUID nodeId : group)
            {
                OperationalJobStatus status = nodeStatuses.get(nodeId);
                if (status == null)
                {
                    if (anyFailed)
                    {
                        LOGGER.warn("Node {} has null status but other nodes have failed — treating as FAILED. " +
                                    "operationId={}", nodeId, operationId);
                        continue;
                    }
                    LOGGER.error("Node {} has null status during finalization check — expected a status entry", nodeId);
                    allTerminal = false;
                    break;
                }
                if (!status.isCompleted())
                {
                    allTerminal = false;
                    break;
                }
                if (status == OperationalJobStatus.FAILED)
                {
                    anyFailed = true;
                }
            }
            if (!allTerminal)
            {
                break;
            }
        }

        if (!allTerminal)
        {
            return;
        }

        OperationalJobStatus overallStatus = anyFailed ? OperationalJobStatus.FAILED : OperationalJobStatus.SUCCEEDED;
        String failureReason = anyFailed ? "One or more nodes failed during operation" : null;
        storageProvider.updateJobStatus(operationId, operationType, overallStatus, failureReason);
        operationalJobCoordinator.clearActive(operationType, operationId);
        LOGGER.info("Job finalized. operationId={} operationType={} status={}", operationId, operationType, overallStatus);
        cleanupOperationState(operationId);
    }

    /**
     * Not retried, as a delayed retry could land after a terminal write and roll the node status back.
     *
     * @return {@code true} if the status was written, {@code false} if the write failed
     */
    private boolean reportNonTerminalNodeStatus(UUID operationId, UUID nodeId, OperationalJobStatus status)
    {
        try
        {
            reportNodeStatus(operationId, nodeId, status);
            return true;
        }
        catch (Exception e)
        {
            LOGGER.error("Failed to report status {} for node {}. operationId={}", status, nodeId, operationId, e);
            return false;
        }
    }

    private int findGroupIndex(UUID nodeId, List<List<UUID>> nodeExecutionOrder)
    {
        for (int i = 0; i < nodeExecutionOrder.size(); i++)
        {
            if (nodeExecutionOrder.get(i).contains(nodeId))
            {
                return i;
            }
        }
        return -1;
    }

    private boolean hasFailedPredecessor(UUID nodeId,
                                         List<List<UUID>> nodeExecutionOrder,
                                         Map<UUID, OperationalJobStatus> nodeStatuses)
    {
        int nodeGroupIndex = findGroupIndex(nodeId, nodeExecutionOrder);
        if (nodeGroupIndex <= 0)
        {
            return false;
        }
        for (UUID predecessorId : nodeExecutionOrder.get(nodeGroupIndex - 1))
        {
            if (nodeStatuses.get(predecessorId) == OperationalJobStatus.FAILED)
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Identifies an execution group within an operation
     */
    private static final class GroupKey
    {
        private final UUID operationId;
        private final int groupIndex;

        private GroupKey(UUID operationId, int groupIndex)
        {
            this.operationId = operationId;
            this.groupIndex = groupIndex;
        }

        @Override
        public boolean equals(Object other)
        {
            if (this == other)
            {
                return true;
            }
            if (!(other instanceof GroupKey))
            {
                return false;
            }
            GroupKey that = (GroupKey) other;
            return groupIndex == that.groupIndex && operationId.equals(that.operationId);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(operationId, groupIndex);
        }
    }

    /**
     * Identifies a node within an operation
     */
    private static final class NodeKey
    {
        private final UUID operationId;
        private final UUID nodeId;

        private NodeKey(UUID operationId, UUID nodeId)
        {
            this.operationId = operationId;
            this.nodeId = nodeId;
        }

        @Override
        public boolean equals(Object other)
        {
            if (this == other)
            {
                return true;
            }
            if (!(other instanceof NodeKey))
            {
                return false;
            }
            NodeKey that = (NodeKey) other;
            return operationId.equals(that.operationId) && nodeId.equals(that.nodeId);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(operationId, nodeId);
        }
    }

    private void cleanupJobsForOperation(UUID operationId)
    {
        for (LocalJob job : localJobManager.activeJobs())
        {
            if (operationId.equals(job.operationId()))
            {
                localJobManager.removeJob(job.operationId(), job.nodeId(), job);
            }
        }
    }

    /**
     * Clears the state and local job handles for a single operation.
     */
    private void cleanupOperationState(UUID operationId)
    {
        predecessorsCompletedAtNanos.keySet().removeIf(key -> key.operationId.equals(operationId));
        decidedTerminalStatuses.keySet().removeIf(key -> key.operationId.equals(operationId));
        timedOutNodes.removeIf(key -> key.operationId.equals(operationId));
        cleanupJobsForOperation(operationId);
    }

    private void pruneInactiveOperationState(Set<UUID> activeOperationIds)
    {
        predecessorsCompletedAtNanos.keySet().removeIf(key -> !activeOperationIds.contains(key.operationId));
        decidedTerminalStatuses.keySet().removeIf(key -> !activeOperationIds.contains(key.operationId));
        timedOutNodes.removeIf(key -> !activeOperationIds.contains(key.operationId));
        for (LocalJob job : localJobManager.activeJobs())
        {
            if (!activeOperationIds.contains(job.operationId()) && job.status().isCompleted())
            {
                localJobManager.removeJob(job.operationId(), job.nodeId(), job);
            }
        }
    }
}
