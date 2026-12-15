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

package org.apache.cassandra.sidecar.adapters.base;

import java.net.UnknownHostException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.management.InstanceNotFoundException;
import javax.management.openmbean.CompositeData;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.net.HostAndPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.sidecar.adapters.base.NodeInfo.NodeState;
import org.apache.cassandra.sidecar.adapters.base.NodeInfo.NodeStatus;
import org.apache.cassandra.sidecar.adapters.base.data.ReplicaGroups;
import org.apache.cassandra.sidecar.adapters.base.exception.OperationUnavailableException;
import org.apache.cassandra.sidecar.adapters.base.jmx.ClusterMembershipJmxOperations;
import org.apache.cassandra.sidecar.adapters.base.jmx.EndpointSnitchJmxOperations;
import org.apache.cassandra.sidecar.adapters.base.jmx.GossipDependentStorageJmxOperations;
import org.apache.cassandra.sidecar.adapters.base.jmx.ReplicaGroupsInfoJmxOperations;
import org.apache.cassandra.sidecar.adapters.base.jmx.StorageJmxOperations;
import org.apache.cassandra.sidecar.common.response.GossipInfoResponse;
import org.apache.cassandra.sidecar.common.response.TokenRangeReplicasResponse;
import org.apache.cassandra.sidecar.common.response.TokenRangeReplicasResponse.ReplicaInfo;
import org.apache.cassandra.sidecar.common.response.TokenRangeReplicasResponse.ReplicaMetadata;
import org.apache.cassandra.sidecar.common.server.JmxClient;
import org.apache.cassandra.sidecar.common.server.cluster.locator.Partitioner;
import org.apache.cassandra.sidecar.common.server.cluster.locator.Token;
import org.apache.cassandra.sidecar.common.server.cluster.locator.TokenRangeReplicas;
import org.apache.cassandra.sidecar.common.server.data.Name;
import org.apache.cassandra.sidecar.common.server.dns.DnsResolver;
import org.apache.cassandra.sidecar.common.server.utils.GossipInfoParser;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static java.util.stream.Collectors.toList;
import static org.apache.cassandra.sidecar.adapters.base.jmx.ClusterMembershipJmxOperations.FAILURE_DETECTOR_OBJ_NAME;
import static org.apache.cassandra.sidecar.adapters.base.jmx.EndpointSnitchJmxOperations.ENDPOINT_SNITCH_INFO_OBJ_NAME;
import static org.apache.cassandra.sidecar.adapters.base.jmx.ReplicaGroupsInfoJmxOperations.REPLICA_GROUPS_INFO_OBJ_NAME;
import static org.apache.cassandra.sidecar.adapters.base.jmx.StorageJmxOperations.STORAGE_SERVICE_OBJ_NAME;
import static org.apache.cassandra.sidecar.common.server.cluster.locator.TokenRangeReplicas.generateTokenRangeReplicas;

/**
 * Aggregates the replica-set by token range
 */
public class TokenRangeReplicaProvider
{

    private interface KeyspaceToRangeMappingFunc extends Function<String, Map<List<String>, List<String>>>
    {
    }

    /**
     * How long the JMX role is taken not to be permitted to describe or execute the ReplicaGroupsInfo MBean before
     * checking again, as permissions can be granted while the sidecar runs
     */
    private static final long ACCESS_DENIED_RECHECK_NANOS = TimeUnit.SECONDS.toNanos(60);
    /** Operation modes of a Cassandra instance that has yet to finish starting, and so to register its MBeans */
    private static final Set<String> STARTING_OPERATION_MODES = new HashSet<>(Arrays.asList("STARTING", "JOINING"));

    protected final JmxClient jmxClient;
    private final DnsResolver dnsResolver;
    /** Whether Cassandra registers the ReplicaGroupsInfo MBean, once found to; it is never unregistered */
    private volatile boolean replicaGroupsInfoRegistered = false;
    /** Whether Cassandra was found to have started without registering the ReplicaGroupsInfo MBean */
    private volatile boolean replicaGroupsInfoAbsent = false;
    /** When the JMX role was last found not to be permitted to describe the MBean, or {@code null} if never */
    private volatile Long describeDeniedSinceNanos = null;
    /** When the JMX role was last found not to be permitted to execute the MBean, or {@code null} if never */
    private volatile Long executeDeniedSinceNanos = null;
    private final AtomicBoolean describeDeniedLogged = new AtomicBoolean(false);
    private final AtomicBoolean executeDeniedLogged = new AtomicBoolean(false);

    private static final Logger LOGGER = LoggerFactory.getLogger(TokenRangeReplicaProvider.class);

    public TokenRangeReplicaProvider(JmxClient jmxClient, DnsResolver dnsResolver)
    {

        this.jmxClient = jmxClient;
        this.dnsResolver = dnsResolver;
    }

    public TokenRangeReplicasResponse tokenRangeReplicas(Name keyspace, Partitioner partitioner)
    {
        Objects.requireNonNull(keyspace, "keyspace must be non-null");

        // Checks gossip is running, whichever MBean the replicas are then built from
        StorageJmxOperations storage = initializeStorageOps();

        // Cassandra versions that support witness replicas report the whole placement, witnesses included, in a
        // single call, so the response is built from one consistent view of the ring
        if (isReplicaGroupsInfoRegistered(storage))
        {
            ReplicaGroups replicaGroups = replicaGroups(keyspace.name());
            if (replicaGroups != null)
            {
                return tokenRangeReplicas(replicaGroups, partitioner);
            }
        }

        List<TokenRangeReplicas> naturalTokenRangeReplicas =
        getTokenRangeReplicas("Natural", keyspace.name(), partitioner, storage::getRangeToEndpointWithPortMap);
        // Pending ranges include bootstrap tokens and leaving endpoints as represented in the Cassandra TokenMetadata
        List<TokenRangeReplicas> pendingTokenRangeReplicas =
        getTokenRangeReplicas("Pending", keyspace.name(), partitioner, storage::getPendingRangeToEndpointWithPortMap);

        // Merge natural and pending range replicas to generate candidates for write-replicas
        List<TokenRangeReplicas> allTokenRangeReplicas = new ArrayList<>(naturalTokenRangeReplicas);
        allTokenRangeReplicas.addAll(pendingTokenRangeReplicas);

        Map<String, String> hostToDatacenter = buildHostToDatacenterMapping(allTokenRangeReplicas);

        // Retrieve map of all token ranges (pending & primary) to endpoints
        List<ReplicaInfo> writeReplicas = writeReplicasFromPendingRanges(allTokenRangeReplicas, hostToDatacenter);

        List<ReplicaInfo> readReplicas = readReplicasFromReplicaMapping(naturalTokenRangeReplicas, hostToDatacenter);
        Map<String, ReplicaMetadata> replicaMetadata = replicaMetadata(allTokenRangeReplicas,
                                                                       storage,
                                                                       hostToDatacenter);

        return new TokenRangeReplicasResponse(writeReplicas,
                                              readReplicas,
                                              replicaMetadata);
    }

    /**
     * Finds out whether Cassandra registers the ReplicaGroupsInfo MBean, which only versions that support witness
     * replicas do.
     * <p>
     * Cassandra accepts JMX connections long before it registers the MBean: during startup, which includes
     * bootstrapping, so possibly for hours. Building the replicas from the StorageService MBean until then would make
     * the response switch from reporting no witnesses to reporting them, so while Cassandra is starting the call
     * fails as unavailable instead. Cassandra registers the MBean before it starts the native transport, so the MBean
     * is known to be absent once the native transport is running.
     *
     * @return {@code true} if the MBean is registered, or {@code false} if the replicas are to be built from the
     * StorageService MBean without witnesses
     * @throws OperationUnavailableException if Cassandra is starting, and so may yet register the MBean
     */
    private boolean isReplicaGroupsInfoRegistered(StorageJmxOperations storage)
    {
        if (replicaGroupsInfoRegistered)
        {
            return true;
        }
        if (replicaGroupsInfoAbsent || isRecent(describeDeniedSinceNanos))
        {
            return false;
        }

        try
        {
            if (checkReplicaGroupsInfoRegistered())
            {
                replicaGroupsInfoRegistered = true;
                LOGGER.info("Cassandra registers {}, so witness replicas are reported", REPLICA_GROUPS_INFO_OBJ_NAME);
                return true;
            }
        }
        catch (SecurityException exception)
        {
            // With JMX authorization, checking requires the DESCRIBE permission on the MBean, without which it
            // could not be executed either
            describeDeniedSinceNanos = System.nanoTime();
            warnAccessDenied(describeDeniedLogged, "describe", exception);
            return false;
        }

        if (storage.isNativeTransportRunning())
        {
            replicaGroupsInfoAbsent = true;
            LOGGER.info("Cassandra does not register {}, so witness replicas are not reported",
                        REPLICA_GROUPS_INFO_OBJ_NAME);
            return false;
        }
        String operationMode = storage.getOperationMode();
        if (STARTING_OPERATION_MODES.contains(operationMode))
        {
            throw new OperationUnavailableException("Cassandra is starting (operation mode " + operationMode
                                                    + "), and the token range replicas are reported once it has "
                                                    + "registered " + REPLICA_GROUPS_INFO_OBJ_NAME
                                                    + " or started the native transport");
        }
        // Cassandra has started, but the native transport has been stopped, so the MBean is not known to be absent
        // and is checked for again on the next call
        LOGGER.debug("Cassandra does not register {} and its native transport is not running, so witness replicas "
                     + "are not reported", REPLICA_GROUPS_INFO_OBJ_NAME);
        return false;
    }

    private static boolean isRecent(@Nullable Long sinceNanos)
    {
        return sinceNanos != null && System.nanoTime() - sinceNanos < ACCESS_DENIED_RECHECK_NANOS;
    }

    private static void warnAccessDenied(AtomicBoolean logged, String permission, SecurityException exception)
    {
        if (logged.compareAndSet(false, true))
        {
            LOGGER.warn("The JMX role is not permitted to {} {}, so token range replicas are reported without "
                        + "witnesses. Cassandra versions that support witness replicas need the role to be granted "
                        + "DESCRIBE and EXECUTE on it.", permission, REPLICA_GROUPS_INFO_OBJ_NAME, exception);
        }
    }

    /**
     * Retrieves the placement of a keyspace from Cassandra's ReplicaGroupsInfo MBean and checks its witnesses.
     * <p>
     * Failures are not recovered from by building the replicas from the StorageService MBean instead: the
     * response would then alternate between reporting witnesses and not, and ranges split differently, depending
     * on which call last failed. Witnesses that do not match the replication factor are rejected, as an
     * unreported witness would be read as a full replica. The MBean being unregistered, as while Cassandra restarts,
     * fails the call as unavailable.
     * <p>
     * The exception is the JMX role not being permitted to execute the MBean, which a role permitted to describe
     * it can be. That fails every call alike, so it is reported the same way as not being permitted to describe
     * it: the replicas are built from the StorageService MBean, without witnesses, and the MBean is not called
     * again until {@link #ACCESS_DENIED_RECHECK_NANOS} has passed.
     *
     * @return the placement, or {@code null} for the replicas to be built from the StorageService MBean instead,
     * which is when the keyspace does not exist, so that it is reported as such, Cassandra reports no ranges, or
     * the JMX role is not permitted to execute the MBean
     */
    @Nullable
    private ReplicaGroups replicaGroups(String keyspace)
    {
        if (isRecent(executeDeniedSinceNanos))
        {
            return null;
        }
        CompositeData data;
        try
        {
            data = initializeReplicaGroupsInfoProxy().replicaGroupsForKeyspaceByDatacenter(keyspace);
        }
        catch (SecurityException exception)
        {
            // Called again only once the recheck interval has passed, rather than failing on every request
            executeDeniedSinceNanos = System.nanoTime();
            warnAccessDenied(executeDeniedLogged, "execute", exception);
            return null;
        }
        catch (RuntimeException exception)
        {
            if (isUnknownKeyspace(exception))
            {
                return null;
            }
            if (hasCause(exception, InstanceNotFoundException.class))
            {
                throw new OperationUnavailableException(REPLICA_GROUPS_INFO_OBJ_NAME + " is not registered, as while "
                                                        + "Cassandra restarts", exception);
            }
            throw exception;
        }
        executeDeniedSinceNanos = null;

        ReplicaGroups replicaGroups = new ReplicaGroups(data);
        if (replicaGroups.readPlacement.isEmpty())
        {
            LOGGER.debug("Cassandra reports no replica groups for keyspace={}", keyspace);
            return null;
        }
        replicaGroups.checkWitnesses();
        return replicaGroups;
    }

    /**
     * @return {@code true} if {@code throwable}, or any exception in its cause chain, is a {@code causeClass}
     */
    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> causeClass)
    {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause())
        {
            if (causeClass.isInstance(cause))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * @return {@code true} if Cassandra's ReplicaGroupsInfo MBean failed because the keyspace does not exist
     */
    @VisibleForTesting
    static boolean isUnknownKeyspace(Throwable throwable)
    {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause())
        {
            if (cause instanceof IllegalArgumentException
                && cause.getMessage() != null
                && cause.getMessage().startsWith("Unknown keyspace"))
            {
                return true;
            }
        }
        return false;
    }

    private TokenRangeReplicasResponse tokenRangeReplicas(ReplicaGroups replicaGroups, Partitioner partitioner)
    {
        Map<String, ReplicaMetadata> replicaMetadata = new HashMap<>(replicaGroups.peers.size());
        for (ReplicaGroups.Peer peer : replicaGroups.peers.values())
        {
            replicaMetadata.put(peer.broadcastAddressAndPort, replicaMetadata(peer.broadcastAddressAndPort,
                                                                              state(peer.nodeState),
                                                                              status(peer.nodeStatus),
                                                                              peer.datacenter));
        }
        return new TokenRangeReplicasResponse(replicaInfos(replicaGroups.writePlacement, replicaGroups.peers, partitioner),
                                              replicaInfos(replicaGroups.readPlacement, replicaGroups.peers, partitioner),
                                              replicaMetadata);
    }

    private static List<ReplicaInfo> replicaInfos(List<ReplicaGroups.RangePlacement> placement,
                                                  Map<Integer, ReplicaGroups.Peer> peers,
                                                  Partitioner partitioner)
    {
        // Sorted by the bounds as tokens, before they are turned into strings
        List<Map.Entry<TokenRangeReplicas, ReplicaInfo>> replicaInfos = new ArrayList<>();
        for (ReplicaGroups.RangePlacement range : placement)
        {
            Map<String, List<String>> replicasByDc = new HashMap<>();
            Map<String, List<String>> witnessesByDc = new HashMap<>();
            for (Map.Entry<String, List<ReplicaGroups.Replica>> byDatacenter : range.replicasByDatacenter.entrySet())
            {
                for (ReplicaGroups.Replica replica : byDatacenter.getValue())
                {
                    String endpoint = endpoint(peers, replica.nodeId);
                    replicasByDc.computeIfAbsent(byDatacenter.getKey(), dc -> new ArrayList<>()).add(endpoint);
                    if (replica.isTransient)
                    {
                        witnessesByDc.computeIfAbsent(byDatacenter.getKey(), dc -> new ArrayList<>()).add(endpoint);
                    }
                }
            }
            // The range that wraps ends at the minimum token; it is reported ending at the maximum token instead, as
            // the StorageService path reports it
            for (TokenRangeReplicas bounds : generateTokenRangeReplicas(Token.from(range.start),
                                                                        Token.from(range.end),
                                                                        partitioner,
                                                                        Collections.emptySet()))
            {
                replicaInfos.add(new AbstractMap.SimpleEntry<>(bounds,
                                                               new ReplicaInfo(bounds.start().toBigInteger().toString(),
                                                                               bounds.end().toBigInteger().toString(),
                                                                               replicasByDc,
                                                                               witnessesByDc)));
            }
        }
        replicaInfos.sort(Map.Entry.comparingByKey());
        return replicaInfos.stream().map(Map.Entry::getValue).collect(toList());
    }

    private static String endpoint(Map<Integer, ReplicaGroups.Peer> peers, int nodeId)
    {
        ReplicaGroups.Peer peer = peers.get(nodeId);
        if (peer == null)
        {
            throw new IllegalStateException("Replica group references node " + nodeId + ", which is not in peer_metadata");
        }
        return peer.broadcastAddressAndPort;
    }

    /**
     * @return the metadata of a replica, from its {@code host:port} endpoint
     */
    private ReplicaMetadata replicaMetadata(String endpoint, String state, String status, String datacenter)
    {
        HostAndPort hap = HostAndPort.fromString(endpoint);
        String fqdn;
        try
        {
            fqdn = dnsResolver.reverseResolve(hap.getHost());
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(String.format("Failed to resolve fqdn for replica %s ", endpoint), e);
        }
        return new ReplicaMetadata(state, status, fqdn, hap.getHost(), hap.getPort(), datacenter);
    }

    /**
     * @return the state reported for a node, from its cluster metadata state
     * @throws IllegalStateException for a state that is not known, rather than reporting the node as stable when
     *                               it may be in transition
     */
    @VisibleForTesting
    static String state(String nodeState)
    {
        switch (nodeState)
        {
            case "JOINED":
                return NodeState.NORMAL.displayName();
            case "REGISTERED":
            case "BOOTSTRAPPING":
                return NodeState.JOINING.displayName();
            case "BOOT_REPLACING":
                return NodeState.REPLACING.displayName();
            case "LEAVING":
            case "LEFT":
                return NodeState.LEAVING.displayName();
            case "MOVING":
                return NodeState.MOVING.displayName();
            default:
                throw new IllegalStateException("Unknown node_state " + nodeState);
        }
    }

    /**
     * @return the status reported for a node, from its failure detector status
     */
    @VisibleForTesting
    static String status(String nodeStatus)
    {
        switch (nodeStatus)
        {
            case "UP":
                return NodeStatus.UP.displayName();
            case "DOWN":
                return NodeStatus.DOWN.displayName();
            default:
                return RingProvider.UNKNOWN;
        }
    }

    private List<TokenRangeReplicas> getTokenRangeReplicas(String rangeType, String keyspace, Partitioner partitioner,
                                                           KeyspaceToRangeMappingFunc rangeMappingSupplier)
    {
        Map<List<String>, List<String>> rangeMappings = rangeMappingSupplier.apply(keyspace);
        LOGGER.debug("{} token range mappings for keyspace={}, rangeMappings={}", rangeType, keyspace, rangeMappings);
        return transformRangeMappings(rangeMappings, partitioner);
    }

    private List<TokenRangeReplicas> transformRangeMappings(Map<List<String>, List<String>> replicaMappings,
                                                            Partitioner partitioner)
    {
        return replicaMappings.entrySet()
                              .stream()
                              .map(entry -> generateTokenRangeReplicas(Token.from(entry.getKey().get(0)),
                                                                       Token.from(entry.getKey().get(1)),
                                                                       partitioner,
                                                                       new HashSet<>(entry.getValue())))
                              .flatMap(Collection::stream)
                              .collect(toList());
    }

    private Map<String, ReplicaMetadata> replicaMetadata(List<TokenRangeReplicas> replicaSet,
                                                         StorageJmxOperations storage,
                                                         Map<String, String> hostToDatacenter)
    {
        List<String> joiningNodes = storage.getJoiningNodesWithPort();
        List<String> leavingNodes = storage.getLeavingNodesWithPort();
        List<String> movingNodes = storage.getMovingNodesWithPort();

        List<String> liveNodes = storage.getLiveNodesWithPort();
        List<String> deadNodes = storage.getUnreachableNodesWithPort();


        String rawGossipInfo = getRawGossipInfo();
        GossipInfoResponse gossipInfo = GossipInfoParser.parse(rawGossipInfo);

        StateWithReplacement state = new StateWithReplacement(joiningNodes, leavingNodes, movingNodes, gossipInfo);
        RingProvider.Status status = new RingProvider.Status(liveNodes, deadNodes);

        return replicaSet.stream()
                         .map(TokenRangeReplicas::replicaSet)
                         .flatMap(Collection::stream)
                         .distinct()
                         .collect(Collectors.toMap(Function.identity(),
                                                   replica -> replicaMetadata(replica,
                                                                              state.of(replica),
                                                                              status.of(replica),
                                                                              hostToDatacenter.get(replica))));
    }

    protected ReplicaGroupsInfoJmxOperations initializeReplicaGroupsInfoProxy()
    {
        return jmxClient.proxy(ReplicaGroupsInfoJmxOperations.class, REPLICA_GROUPS_INFO_OBJ_NAME);
    }

    protected boolean checkReplicaGroupsInfoRegistered()
    {
        return jmxClient.isRegistered(REPLICA_GROUPS_INFO_OBJ_NAME);
    }

    protected EndpointSnitchJmxOperations initializeEndpointProxy()
    {
        return jmxClient.proxy(EndpointSnitchJmxOperations.class, ENDPOINT_SNITCH_INFO_OBJ_NAME);
    }

    protected StorageJmxOperations initializeStorageOps()
    {
        return new GossipDependentStorageJmxOperations(jmxClient.proxy(StorageJmxOperations.class,
                                                                       STORAGE_SERVICE_OBJ_NAME));
    }

    protected String getRawGossipInfo()
    {
        return jmxClient.proxy(ClusterMembershipJmxOperations.class, FAILURE_DETECTOR_OBJ_NAME)
                        .getAllEndpointStatesWithPort();
    }

    private List<ReplicaInfo> writeReplicasFromPendingRanges(List<TokenRangeReplicas> tokenRangeReplicaSet,
                                                             Map<String, String> hostToDatacenter)
    {
        // Candidate write-replica mappings are normalized by consolidating overlapping ranges
        return TokenRangeReplicas.normalize(tokenRangeReplicaSet).stream()
                                 .map(range -> buildReplicaInfo(hostToDatacenter, range))
                                 .collect(toList());
    }

    private List<ReplicaInfo> readReplicasFromReplicaMapping(List<TokenRangeReplicas> naturalTokenRangeReplicas,
                                                             Map<String, String> hostToDatacenter)
    {
        return naturalTokenRangeReplicas.stream()
                                        .sorted()
                                        .map(rep -> buildReplicaInfo(hostToDatacenter, rep))
                                        .collect(toList());
    }

    @NotNull
    private static ReplicaInfo buildReplicaInfo(Map<String, String> hostToDatacenter, TokenRangeReplicas rep)
    {
        Map<String, List<String>> replicasByDc = replicasByDataCenter(hostToDatacenter, rep.replicaSet());

        return new ReplicaInfo(rep.start().toBigInteger().toString(),
                               rep.end().toBigInteger().toString(),
                               replicasByDc);
    }

    private Map<String, String> buildHostToDatacenterMapping(List<TokenRangeReplicas> replicaSet)
    {
        EndpointSnitchJmxOperations endpointSnitchInfo = initializeEndpointProxy();

        return replicaSet.stream()
                         .map(TokenRangeReplicas::replicaSet)
                         .flatMap(Collection::stream)
                         .distinct()
                         .collect(Collectors.toMap(Function.identity(),
                                                   (String host) -> getDatacenter(endpointSnitchInfo, host)));
    }

    private String getDatacenter(EndpointSnitchJmxOperations endpointSnitchInfo, String host)
    {
        try
        {
            return endpointSnitchInfo.getDatacenter(host);
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    @NotNull
    private static Map<String, List<String>> replicasByDataCenter(Map<String, String> hostToDatacenter,
                                                                  Collection<String> replicas)
    {

        Map<String, List<String>> dcReplicaMapping = new HashMap<>();

        replicas.stream()
                .filter(hostToDatacenter::containsKey)
                .forEach(item -> dcReplicaMapping.computeIfAbsent(hostToDatacenter.get(item), v -> new ArrayList<>())
                                                 .add(item));
        return dcReplicaMapping;
    }

    /**
     * We want to identity a joining node, to replace a dead node, differently from a newly joining node. To
     * do this we analyze gossip info and set 'Replacing' state for node replacing a dead node.
     * {@link StateWithReplacement} is used to set replacing state for a node.
     *
     * <p>We are adding this state for token range replica provider endpoint. To send out replicas for a
     * range along with state of replicas including replacing state.
     */
    static class StateWithReplacement extends RingProvider.State
    {
        private final GossipInfoResponse gossipInfo;

        StateWithReplacement(List<String> joiningNodes, List<String> leavingNodes, List<String> movingNodes,
                             GossipInfoResponse gossipInfo)
        {
            super(joiningNodes, leavingNodes, movingNodes);
            this.gossipInfo = gossipInfo;
        }

        /**
         * This method returns state of a node and accounts for a new 'Replacing' state if the node is
         * replacing a dead node. For returning this state, the method checks status of the node in gossip
         * information.
         *
         * @param endpoint node information represented usually in form of 'ip:port'
         * @return Node status
         */
        @Override
        String of(String endpoint)
        {
            if (joiningNodes.contains(endpoint))
            {
                GossipInfoResponse.GossipInfo gossipInfoEntry = gossipInfo.get(endpoint);

                if (gossipInfoEntry != null)
                {
                    LOGGER.debug("Found gossipInfoEntry={}", gossipInfoEntry);
                    String hostStatus = gossipInfoEntry.status();
                    String hostStatusWithPort = gossipInfoEntry.statusWithPort();
                    if ((hostStatus != null && hostStatus.startsWith("BOOT_REPLACE,")) ||
                        (hostStatusWithPort != null && hostStatusWithPort.startsWith("BOOT_REPLACE,")))
                    {
                        return NodeState.REPLACING.displayName();
                    }
                }
            }
            return super.of(endpoint);
        }
    }
}
