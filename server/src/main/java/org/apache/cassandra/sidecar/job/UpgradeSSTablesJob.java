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

import java.util.List;
import java.util.Objects;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.vertx.core.Future;
import org.apache.cassandra.sidecar.common.data.OperationType;
import org.apache.cassandra.sidecar.common.server.StorageOperations;
import org.apache.cassandra.sidecar.common.server.utils.ThrowableUtils;
import org.apache.cassandra.sidecar.concurrent.TaskExecutorPool;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;

/**
 * Implementation of {@link OperationalJob} that runs {@code nodetool upgradesstables} on a single node.
 * Keyspaces are upgraded sequentially, as nodetool does.
 */
public class UpgradeSSTablesJob extends OperationalJob
{
    private static final Logger LOGGER = LoggerFactory.getLogger(UpgradeSSTablesJob.class);
    private static final String OPERATION = "upgradesstables";
    private static final String COMPACTION_INTERRUPTED_EXCEPTION = "org.apache.cassandra.db.compaction.CompactionInterruptedException";
    private static final int MAX_ATTEMPTS = 5;
    private static final long RETRY_DELAY_MILLIS = 500;

    private final StorageOperations storageOperations;
    private final TaskExecutorPool executorPool;
    private final List<String> keyspaces;
    private final List<String> tables;
    private final int jobs;
    private final boolean includeAllSSTables;
    private final Long maxSSTableTimestamp;
    private final long retryDelayMillis;

    public UpgradeSSTablesJob(UUID jobId,
                              @Nullable UUID nodeId,
                              StorageOperations storageOperations,
                              TaskExecutorPool executorPool,
                              List<String> keyspaces,
                              @Nullable List<String> tables,
                              int jobs,
                              boolean includeAllSSTables,
                              @Nullable Long maxSSTableTimestamp)
    {
        this(jobId, nodeId, storageOperations, executorPool, keyspaces, tables, jobs, includeAllSSTables,
             maxSSTableTimestamp, RETRY_DELAY_MILLIS);
    }

    @VisibleForTesting
    UpgradeSSTablesJob(UUID jobId,
                       @Nullable UUID nodeId,
                       StorageOperations storageOperations,
                       TaskExecutorPool executorPool,
                       List<String> keyspaces,
                       @Nullable List<String> tables,
                       int jobs,
                       boolean includeAllSSTables,
                       @Nullable Long maxSSTableTimestamp,
                       long retryDelayMillis)
    {
        super(jobId, nodeId);
        this.storageOperations = storageOperations;
        this.executorPool = executorPool;
        this.keyspaces = keyspaces;
        this.tables = tables;
        this.jobs = jobs;
        this.includeAllSSTables = includeAllSSTables;
        this.maxSSTableTimestamp = maxSSTableTimestamp;
        this.retryDelayMillis = retryDelayMillis;
    }

    /**
     * One upgradesstables job per node. The job tracker spans every instance this sidecar manages, so only
     * jobs on the same node conflict. This ownership lasts for the current Sidecar process. Cassandra can continue
     * an active JMX call after Sidecar restarts, but the new process cannot reconstruct that local job.
     */
    @Override
    public boolean hasConflict(@NotNull List<OperationalJob> sameOperationJobs)
    {
        UUID nodeId = nodeId();
        return sameOperationJobs.stream().anyMatch(job -> Objects.equals(job.nodeId(), nodeId));
    }

    @Override
    protected Future<Void> executeInternal()
    {
        LOGGER.info("Executing upgradesstables operation. jobId={} keyspaces={} tables={} jobs={} includeAllSSTables={} "
                    + "maxSSTableTimestamp={}", jobId(), keyspaces, tables, jobs, includeAllSSTables, maxSSTableTimestamp);
        return executorPool.executeBlocking(() -> {
            for (String keyspace : keyspaces)
            {
                int status = upgradeSSTables(keyspace);
                if (status != 0)
                {
                    // 1 = aborted, 2 = unable to cancel; both leave the keyspace unfinished
                    throw new RuntimeException(String.format(
                    "upgradesstables did not complete successfully for keyspace=%s status=%d", keyspace, status));
                }
            }
            return null;
        }, false);
    }

    private int upgradeSSTables(String keyspace) throws Exception
    {
        for (int attempt = 1; attempt < MAX_ATTEMPTS; attempt++)
        {
            try
            {
                return storageOperations.upgradeSSTables(keyspace, includeAllSSTables, maxSSTableTimestamp, jobs, tables);
            }
            catch (Exception e)
            {
                if (ThrowableUtils.getCause(e, UpgradeSSTablesJob::isCompactionInterrupted) == null)
                {
                    throw e;
                }
                LOGGER.warn("upgradesstables hit CompactionInterruptedException, retrying. jobId={} keyspace={} attempt={}",
                            jobId(), keyspace, attempt, e);
                Thread.sleep(retryDelayMillis);
            }
        }
        return storageOperations.upgradeSSTables(keyspace, includeAllSSTables, maxSSTableTimestamp, jobs, tables);
    }

    private static boolean isCompactionInterrupted(Throwable throwable)
    {
        if (throwable.getClass().getName().equals(COMPACTION_INTERRUPTED_EXCEPTION))
        {
            return true;
        }
        return throwable instanceof ClassNotFoundException
               && throwable.getMessage() != null
               && throwable.getMessage().startsWith(COMPACTION_INTERRUPTED_EXCEPTION);
    }

    @Override
    public OperationType operationType()
    {
        return OperationType.UPGRADESSTABLES;
    }

    @Override
    public String name()
    {
        return OPERATION;
    }
}
