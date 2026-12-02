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

package org.apache.cassandra.sidecar.adapters.base.jmx;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * An interface that pulls methods from the Cassandra Storage Service Proxy
 */
public interface StorageJmxOperations
{
    String STORAGE_SERVICE_OBJ_NAME = "org.apache.cassandra.db:type=StorageService";

    /**
     * Retrieve the list of live nodes in the cluster, where "liveness" is
     * determined by the failure detector of the node being queried.
     *
     * @return set of IP addresses, as Strings
     */
    List<String> getLiveNodesWithPort();

    /**
     * Retrieve the list of unreachable nodes in the cluster, as determined
     * by this node's failure detector.
     *
     * @return set of IP addresses, as Strings
     */
    List<String> getUnreachableNodesWithPort();

    /**
     * Retrieve the list of nodes currently bootstrapping into the ring.
     *
     * @return set of IP addresses, as Strings
     */
    List<String> getJoiningNodesWithPort();

    /**
     * Retrieve the list of nodes currently leaving the ring.
     *
     * @return set of IP addresses, as Strings
     */
    List<String> getLeavingNodesWithPort();

    /**
     * Retrieve the list of nodes currently moving in the ring.
     *
     * @return set of IP addresses, as Strings
     */
    List<String> getMovingNodesWithPort();

    /**
     * Human-readable load value.  Keys are IP addresses.
     */
    Map<String, String> getLoadMapWithPort();

    /**
     * Retrieve a map of tokens to endpoints, including the bootstrapping
     * ones.
     *
     * @return a map of tokens to endpoints in ascending order
     */
    Map<String, String> getTokenToEndpointWithPortMap();

    /**
     * Effective ownership is % of the data each node owns given the keyspace
     * we calculate the percentage using replication factor.
     * If Keyspace == null, this method will try to verify if all the keyspaces
     * in the cluster have the same replication strategies and if yes then we will
     * use the first else an empty Map is returned.
     */
    Map<String, Float> effectiveOwnershipWithPort(String keyspace) throws IllegalStateException;

    /**
     * given a list of tokens (representing the nodes in the cluster), returns
     * a mapping from {@code "token -> %age of cluster owned by that token"}
     */
    Map<String, Float> getOwnershipWithPort();

    /**
     * Retrieve the mapping of endpoint to host ID
     */
    Map<String, String> getEndpointWithPortToHostId();

    /**
     * Takes the snapshot of a multiple column family from different keyspaces. A snapshot name must be specified.
     *
     * @param tag      the tag given to the snapshot; may not be null or empty
     * @param options  map of options, for example ttl, skipFlush
     * @param entities list of keyspaces / tables in the form of empty | ks1 ks2 ... | ks1.cf1,ks2.cf2,...
     * @throws IOException in certain versions of Cassandra.
     */
    void takeSnapshot(String tag, Map<String, String> options, String... entities) throws IOException;

    /**
     * Remove the snapshot with the given name from the given keyspaces.
     *
     * @param tag           the tag used to create the snapshot (name of the snapshot)
     * @param keyspaceNames an optional list of keyspaces
     */
    void clearSnapshot(String tag, String... keyspaceNames);

    /**
     * Retrieve the list of node endpoints by token range for the given keyspace
     *
     * @param keyspace the keyspace in Cassandra
     * @return Returns a mapping of token range (represented by the first two entries in the key) to
     * a list of endpoints
     */
    Map<List<String>, List<String>> getRangeToEndpointWithPortMap(String keyspace);

    /**
     * Retrieve the list of pending node endpoints by token range for the given keyspace
     *
     * @param keyspace the keyspace in Cassandra
     * @return Returns a mapping of token range (represented by the first two entries in the key) to
     * a list of endpoints
     */
    Map<List<String>, List<String>> getPendingRangeToEndpointWithPortMap(String keyspace);

    /**
     * @return {@code true} if gossip is running, {@code false} otherwise
     */
    boolean isGossipRunning();

    /**
     * Get the list of all data file locations from Cassandra's configuration
     *
     * @return String array of all locations
     */
    String[] getAllDataFileLocations();

    /**
     * Force cleanup the data of the tables in the keyspace. All partitions that out of the range are removed
     *
     * @param jobs         job concurrency
     * @param keyspaceName keyspace of the table to clean
     * @param tables       tables to clean
     * @return status code. 0: success; 1: aborted; 2: unable to cancel
     * @throws IOException          i/o exception during cleanup
     * @throws ExecutionException   it does not really throw but declared in MBean
     * @throws InterruptedException it does not really throw but declared in MBean
     */
    int forceKeyspaceCleanup(int jobs, String keyspaceName, String... tables) throws IOException, ExecutionException, InterruptedException;

    /**
     * Rewrite sstables (for the specified tables) that are not on the current version, thus upgrading them to the
     * current version.
     *
     * <p>This four-argument method supports Cassandra 4.0. Cassandra 4.1 deprecates it in favor of a
     * max-timestamp overload. Newer versions forward this call with {@code Long.MAX_VALUE}, which matches nodetool
     * without {@code --max-timestamp}.</p>
     *
     * @param keyspaceName          keyspace of the tables to upgrade
     * @param excludeCurrentVersion when {@code true}, skip sstables already on the current version
     * @param jobs                  number of sstables to upgrade simultaneously; 0 uses all available compaction threads
     * @param tableNames            tables to upgrade; empty upgrades all tables in the keyspace
     * @return status code. 0: success; 1: aborted; 2: unable to cancel
     * @throws IOException          i/o exception during upgrade
     * @throws ExecutionException   it does not really throw but declared in MBean
     * @throws InterruptedException it does not really throw but declared in MBean
     */
    int upgradeSSTables(String keyspaceName, boolean excludeCurrentVersion, int jobs, String... tableNames)
    throws IOException, ExecutionException, InterruptedException;

    /**
     * Rewrite sstables (for the specified tables) that are not on the current version and were created at or before
     * {@code maxSSTableTimestamp}, thus upgrading them to the current version.
     *
     * <p>This overload is available in Cassandra 4.1 and later.</p>
     *
     * @param keyspaceName          keyspace of the tables to upgrade
     * @param excludeCurrentVersion when {@code true}, skip sstables already on the current version
     * @param maxSSTableTimestamp   skip sstables created after this time, in epoch milliseconds
     * @param jobs                  number of sstables to upgrade simultaneously; 0 uses all available compaction threads
     * @param tableNames            tables to upgrade; empty upgrades all tables in the keyspace
     * @return status code. 0: success; 1: aborted; 2: unable to cancel
     * @throws IOException          i/o exception during upgrade
     * @throws ExecutionException   it does not really throw but declared in MBean
     * @throws InterruptedException it does not really throw but declared in MBean
     */
    int upgradeSSTables(String keyspaceName, boolean excludeCurrentVersion, long maxSSTableTimestamp, int jobs,
                        String... tableNames)
    throws IOException, ExecutionException, InterruptedException;

    /**
     * Triggers the node decommission operation
     *
     * @param force force decommission, bypassing RF checks, when this flag is set
     */
    void decommission(boolean force) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException;

    /**
     * Triggers the node drain operation
     */
    void drain() throws IOException, InterruptedException, ExecutionException;

    /**
     * Fetch the operation-mode of the node
     *
     * @return string representation of the operation-mode
     */
    String getOperationMode();

    /**
     * Returns the name of the cluster
     *
     * @return the name of the cluster
     */
    String getClusterName();

    /**
     * Triggers stop native transport
     */
    void stopNativeTransport();

    /**
     * Triggers start native transport
     */
    void startNativeTransport();

    /**
     * Triggers stop gossip
     */
    void stopGossiping();

    /**
     * Triggers start gossip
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
    long getCompactionThroughtputBytesPerSec();

    /**
     * Returns the current compaction throughput in megabytes per second.
     * This method provides the throughput measurement in megabytes per second from Cassandra's StorageServiceMBean.
     * Note: The method name uses "Mb" to match Cassandra's StorageServiceMBean method naming convention,
     * but the actual unit returned is megabytes (MB) per second.
     *
     * @return the current compaction throughput in megabytes per second, or 0 if throughput cannot be determined
     */
    int getCompactionThroughputMbPerSec();

    /**
     * Triggers the node move operation to move this node to a new token
     *
     * @param newToken the new token for the node to move to
     */
    void move(String newToken) throws IOException;

    /**
     * Trigger an async repair operation for the given keyspace and options
     * @param keyspace keyspace to be repaired
     * @param options repair options
     * @return repair command number, or 0 if nothing to repair
     */
    int repairAsync(String keyspace, Map<String, String> options);

    /**
     * Get the status of a given parent repair session.
     * @param cmd the int reference returned when issuing the repair
     * @return status of parent repair from ParentRepairStatus
     * followed by final message or messages of the session
     */
    List<String> getParentRepairStatus(int cmd);
}
