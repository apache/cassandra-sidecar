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

package org.apache.cassandra.sidecar.adapters.base.data;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.management.openmbean.CompositeData;

import static org.apache.cassandra.sidecar.adapters.base.data.CompositeDataUtil.extractValue;

/**
 * Representation of the replica placement of a keyspace, as returned by Cassandra's
 * {@code ReplicaGroupsInfo.replicaGroupsForKeyspaceByDatacenter}.
 * <p>
 * Replicas are identified by node id, which {@link #peers} resolves to a node's address, datacenter and state. The
 * arrays in the response are unordered, so everything is indexed by key rather than position.
 */
public class ReplicaGroups
{
    /** The keyspace's replication settings, which the witnesses in the placement were assigned from */
    public final ReplicationScope replication;
    /** Token ranges and their replicas for reads */
    public final List<RangePlacement> readPlacement;
    /** Token ranges and their replicas for writes, including pending replicas */
    public final List<RangePlacement> writePlacement;
    /** Node id to the peer it identifies, for every node in either placement */
    public final Map<Integer, Peer> peers;

    public ReplicaGroups(CompositeData data)
    {
        CompositeData placement = extractValue(data, "placement");
        this.replication = ReplicationScope.parse(extractValue(placement, "replication_scope"));
        this.readPlacement = parsePlacement(extractValue(placement, "read_placement"));
        this.writePlacement = parsePlacement(extractValue(placement, "write_placement"));
        CompositeData[] peerMetadata = extractValue(data, "peer_metadata");
        Map<Integer, Peer> peers = new HashMap<>(peerMetadata.length);
        for (CompositeData peer : peerMetadata)
        {
            Peer parsed = new Peer(peer);
            peers.put(parsed.nodeId, parsed);
        }
        this.peers = Collections.unmodifiableMap(peers);
    }

    /**
     * Checks the reported witnesses can be relied on, as an unreported witness would be read as a full replica.
     * <p>
     * The read placement is checked against the replication factor. The write placement cannot be: during a range
     * movement it also holds pending replicas, beyond what the replication factor assigns, and that may not show in
     * the replica count when a datacenter has fewer nodes than the replication factor. Instead, wherever a write
     * range has the same replicas as the read range with the same bounds, its witnesses must be witnesses for reads
     * too.
     * <p>
     * They need not all be: during a range movement, Cassandra makes a replica that is changing from witness to
     * full a full replica for writes before it is one for reads. The reverse cannot happen, as a replica is only a
     * witness for writes if it is a witness both before and after the movement, and reporting a full replica as a
     * witness for writes would have it skipped by clients writing to full replicas only.
     *
     * @throws IllegalStateException if the witnesses do not match the replication factor, or the write placement
     *                               reports a witness that is a full replica for reads of the same replicas
     */
    public void checkWitnesses()
    {
        Map<List<String>, RangePlacement> readByBounds = new HashMap<>(readPlacement.size());
        for (RangePlacement range : readPlacement)
        {
            replication.checkWitnesses(range);
            readByBounds.put(Arrays.asList(range.start, range.end), range);
        }
        for (RangePlacement write : writePlacement)
        {
            RangePlacement read = readByBounds.get(Arrays.asList(write.start, write.end));
            if (read == null)
            {
                // The range is being split or merged by a range movement
                continue;
            }
            for (Map.Entry<String, List<Replica>> byDatacenter : write.replicasByDatacenter.entrySet())
            {
                List<Replica> readReplicas = read.replicasByDatacenter.getOrDefault(byDatacenter.getKey(),
                                                                                    Collections.emptyList());
                if (nodeIds(byDatacenter.getValue(), false).equals(nodeIds(readReplicas, false))
                    && !nodeIds(readReplicas, true).containsAll(nodeIds(byDatacenter.getValue(), true)))
                {
                    throw new IllegalStateException(String.format(
                    "Cassandra reported witnesses %s for writes, which are not all witnesses for reads (%s), of range "
                    + "(%s, %s] in datacenter %s, which has the same replicas for both",
                    nodeIds(byDatacenter.getValue(), true), nodeIds(readReplicas, true),
                    write.start, write.end, byDatacenter.getKey()));
                }
            }
        }
    }

    private static Set<Integer> nodeIds(List<Replica> replicas, boolean witnessesOnly)
    {
        Set<Integer> nodeIds = new TreeSet<>();
        for (Replica replica : replicas)
        {
            if (!witnessesOnly || replica.isTransient)
            {
                nodeIds.add(replica.nodeId);
            }
        }
        return nodeIds;
    }

    private static List<RangePlacement> parsePlacement(CompositeData[] ranges)
    {
        List<RangePlacement> placement = new ArrayList<>(ranges.length);
        for (CompositeData range : ranges)
        {
            placement.add(new RangePlacement(range));
        }
        return Collections.unmodifiableList(placement);
    }

    /**
     * The replicas of one token range, {@code (start, end]}, grouped by datacenter
     */
    public static class RangePlacement
    {
        /** Exclusive start of the range */
        public final String start;
        /** Inclusive end of the range. The range that wraps ends at the partitioner's minimum token. */
        public final String end;
        /** Datacenter to the replicas of the range in that datacenter */
        public final Map<String, List<Replica>> replicasByDatacenter;

        RangePlacement(CompositeData data)
        {
            // Only the items the sidecar uses are read, so that Cassandra changing any other item, such as
            // last_modified, does not make the placement unreadable
            this.start = extractValue(data, "token_range_start");
            this.end = extractValue(data, "token_range_end");
            CompositeData[] groups = extractValue(data, "replica_groups_by_datacenter");
            Map<String, List<Replica>> replicasByDatacenter = new HashMap<>(groups.length);
            for (CompositeData group : groups)
            {
                CompositeData[] replicaGroup = extractValue(group, "replica_group");
                List<Replica> replicas = new ArrayList<>(replicaGroup.length);
                for (CompositeData replica : replicaGroup)
                {
                    replicas.add(new Replica(replica));
                }
                replicasByDatacenter.put(extractValue(group, "datacenter"), Collections.unmodifiableList(replicas));
            }
            this.replicasByDatacenter = Collections.unmodifiableMap(replicasByDatacenter);
        }
    }

    /**
     * A replica of a token range
     */
    public static class Replica
    {
        public final int nodeId;
        /** {@code true} for a witness (transient) replica, which does not hold complete data */
        public final boolean isTransient;

        Replica(CompositeData data)
        {
            this.nodeId = extractValue(data, "node_id");
            String replicaType = extractValue(data, "replica_type");
            // Anything else is rejected rather than read as full, so that a witness is never reported as a full
            // replica if Cassandra changes how it names replica types
            switch (replicaType)
            {
                case "FULL":
                    this.isTransient = false;
                    break;
                case "TRANSIENT":
                    this.isTransient = true;
                    break;
                default:
                    throw new IllegalStateException("Unknown replica_type " + replicaType + " for node " + nodeId);
            }
        }
    }

    /**
     * A node that appears in the placement
     */
    public static class Peer
    {
        public final int nodeId;
        public final String datacenter;
        /** The node's internode address, as {@code host:port} */
        public final String broadcastAddressAndPort;
        /** The cluster metadata state, e.g. {@code JOINED} or {@code BOOTSTRAPPING} */
        public final String nodeState;
        /** {@code UP} or {@code DOWN}, as seen by this node's failure detector */
        public final String nodeStatus;

        Peer(CompositeData data)
        {
            // Only the items the sidecar uses are read, so that Cassandra changing any other item, such as rack or
            // native_address_and_port, does not make the peers unreadable
            this.nodeId = extractValue(data, "node_id");
            this.datacenter = extractValue(data, "datacenter");
            this.broadcastAddressAndPort = extractValue(data, "broadcast_address_and_port");
            this.nodeState = extractValue(data, "node_state");
            this.nodeStatus = extractValue(data, "node_status");
        }
    }
}
