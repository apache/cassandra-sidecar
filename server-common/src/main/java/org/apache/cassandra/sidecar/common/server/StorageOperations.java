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

package org.apache.cassandra.sidecar.common.server;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.apache.cassandra.sidecar.common.response.RingResponse;
import org.apache.cassandra.sidecar.common.response.TokenRangeReplicasResponse;
import org.apache.cassandra.sidecar.common.server.data.Name;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * An interface that defines interactions with the storage system in Cassandra.
 */
public interface StorageOperations
{
    /**
     * Takes the snapshot of a multiple column family from different keyspaces. A snapshot name must be specified.
     *
     * @param tag      the tag given to the snapshot; may not be null or empty
     * @param keyspace the keyspace in the Cassandra database to use for the snapshot
     * @param table    the table in the Cassandra database to use for the snapshot
     * @param options  map of options, for example ttl, skipFlush
     */
    void takeSnapshot(@NotNull String tag, @NotNull String keyspace, @NotNull String table,
                      @Nullable Map<String, String> options);

    /**
     * Remove the snapshot with the given {@code tag} from the given {@code keyspace}/{@code table}.
     *
     * @param tag      the tag used to create the snapshot (name of the snapshot)
     * @param keyspace the keyspace in the Cassandra database to use for the snapshot
     * @param table    the table in the Cassandra database to use for the snapshot
     */
    void clearSnapshot(@NotNull String tag, @NotNull String keyspace, @NotNull String table);

    /**
     * Get the ring view of the cluster
     *
     * @param keyspace keyspace to check the data ownership; Cassandra selects a keyspace if null value is passed.
     * @return ring view
     * @throws UnknownHostException when hostname of peer Cassandra nodes cannot be resolved
     *
     * TODO: refactor. Do not return http response payload object from this layer.
     */
    RingResponse ring(@Nullable Name keyspace) throws UnknownHostException;

    /**
     * Get the token ranges and the corresponding read and write replicas by datacenter
     *
     * @param keyspace    the keyspace in the Cassandra database
     * @param partitioner token partitioner used for token assignment
     * @return token range to read and write replica mappings
     *
     * TODO: refactor. Do not return http response payload object from this layer.
     */
    TokenRangeReplicasResponse tokenRangeReplicas(@NotNull Name keyspace,
                                                  @NotNull String partitioner);

    /**
     * @return the list of all data file locations for the Cassandra instance
     */
    List<String> dataFileLocations();

    /**
     * Clean up the data of the specified and remove the keys no longer belongs to the Cassandra node.
     *
     * @param keyspace keyspace of the table to clean
     * @param table table to clean
     * @param concurrency concurrency of the cleanup (compaction) job.
     *                    Note that it cannot exceed the configured `concurrent_compactors` in Cassandra
     * @throws IOException i/o exception during cleanup
     * @throws ExecutionException it does not really throw but declared in MBean
     * @throws InterruptedException it does not really throw but declared in MBean
     */
    void outOfRangeDataCleanup(@NotNull String keyspace, @NotNull String table, int concurrency)
    throws IOException, ExecutionException, InterruptedException;

    /**
     * Similar to {@link #outOfRangeDataCleanup(String, String, int)}, but use 1 for concurrency
     */
    default void outOfRangeDataCleanup(@NotNull String keyspace, @NotNull String table)
    throws IOException, ExecutionException, InterruptedException
    {
        outOfRangeDataCleanup(keyspace, table, 1);
    }

    /**
     * Rewrite the sstables that are not on the current version to the current version, i.e. nodetool upgradesstables.
     *
     * @param keyspace            keyspace of the tables to upgrade
     * @param includeAllSSTables  when {@code true}, upgrade even sstables already on the current version (nodetool -a)
     * @param maxSSTableTimestamp upgrade only sstables created at or before this time in epoch milliseconds
     *                            (nodetool -t); {@code null} applies no limit
     * @param jobs                number of sstables to upgrade simultaneously; 0 uses all available compaction threads
     * @param tables              tables to upgrade; empty or {@code null} upgrades all tables in the keyspace
     * @return status code. 0: success; 1: aborted; 2: unable to cancel
     * @throws IOException          i/o exception during upgrade
     * @throws ExecutionException   it does not really throw but declared in MBean
     * @throws InterruptedException it does not really throw but declared in MBean
     */
    int upgradeSSTables(@NotNull String keyspace, boolean includeAllSSTables, @Nullable Long maxSSTableTimestamp,
                        int jobs, @Nullable List<String> tables)
    throws IOException, ExecutionException, InterruptedException;

    /**
     * @return the operation-mode of the Cassandra instance
     */
    String operationMode();

    /**
     * Triggers the node decommission operation
     *
     * @param force force decommission, bypassing RF checks, when this flag is set
     */
    void decommission(boolean force);

    /**
     * Triggers the node drain operation
     */
    void drain() throws IOException, InterruptedException, ExecutionException;

    /**
     * @return returns true if gossip is running, false otherwise
     */
    boolean isGossipRunning();

    /**
     * Returns the name of the cluster
     *
     * @return the name of the cluster
     */
    String clusterName();

    /**
     * Triggers a repair operation for the given keyspace and options
     *
     * @param keyspace keyspace for the repair operation
     * @param options  repair options
     * @return an integer value representing the status of the repair operation; Only returns 0 for replication factor 1
     * which can be used as a reference to check for the status of the repair session via  {@link #getParentRepairStatus(int)}.
     */
    int repairAsync(String keyspace, Map<String, String> options);

    /**
     * Get the status of a given parent repair session.
     *
     * @param cmd the integer value representing a reference to a repair session
     * @return status of parent repair
     */
    List<String> getParentRepairStatus(int cmd);

    /**
     * Triggers stop native transport of the Cassandra node
     */
    void stopNativeTransport();

    /**
     * Triggers start native transport of the Cassandra node
     */
    void startNativeTransport();

    /**
     * Triggers stop gossip of the Cassandra node
     */
    void stopGossiping();

    /**
     * Triggers start gossip of the Cassandra node
     */
    void startGossiping();

    /**
     * Returns the number of concurrent compactors configured for the node
     *
     * @return number of concurrent compactors
     */
    int getConcurrentCompactors();

    /**
     * Returns the current compaction throughput in bytes per second.
     * This method provides the throughput measurement in bytes per second, which is useful
     * for calculating estimated completion times and remaining work for active compactions.
     * Spelling of throughput is internationally wrong to match the method name in Cassandra StorageServiceMBean.
     *
     * @return the current compaction throughput in bytes per second, or 0 if throughput cannot be determined
     */
    long getCompactionThroughputBytesPerSec();

    /**
     * Returns the current compaction throughput in megabytes per second.
     * This method provides the throughput measurement in megabytes per second from Cassandra's StorageServiceMBean.
     *
     * @return the current compaction throughput in megabytes per second, or 0 if throughput cannot be determined
     */
    int getCompactionThroughputMbPerSec();

    /**
     * Triggers the node move operation to move the node to a new token.
     *
     * @param newToken the new token for the node to move to
     */
    void move(String newToken) throws IOException;
}
