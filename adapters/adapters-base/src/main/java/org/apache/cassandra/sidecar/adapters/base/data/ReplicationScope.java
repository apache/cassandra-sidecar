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

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The replication settings of a keyspace, parsed from the {@code replication_scope} that Cassandra's
 * {@code ReplicaGroupsInfo} MBean reports with the placement, so that the reported witnesses can be checked against
 * the replication factor they were assigned from.
 * <p>
 * Cassandra reports the scope as {@code base(<ReplicationParams>)}, where the parameters are formatted as
 * {@code ReplicationParams{class=<strategy class>, <option>=<value>, ...}}. A replica count is either a total, such
 * as {@code 3}, or a total and how many of those are witnesses, such as {@code 3/1}.
 */
public final class ReplicationScope
{
    private static final Pattern SCOPE = Pattern.compile("base\\(ReplicationParams\\{(.*)\\}\\)");
    private static final Pattern REPLICA_COUNT = Pattern.compile("(\\d+)(?:/(\\d+))?");
    private static final String CLASS = "class";
    private static final String NETWORK_TOPOLOGY_STRATEGY = "NetworkTopologyStrategy";
    private static final String SIMPLE_STRATEGY = "SimpleStrategy";
    private static final String REPLICATION_FACTOR = "replication_factor";

    /** Datacenter to its replica counts, for {@code NetworkTopologyStrategy}; empty otherwise */
    private final Map<String, ReplicaCounts> byDatacenter;
    /** The cluster-wide replica counts, for {@code SimpleStrategy}; {@code null} otherwise */
    private final ReplicaCounts clusterWide;

    private ReplicationScope(Map<String, ReplicaCounts> byDatacenter, ReplicaCounts clusterWide)
    {
        this.byDatacenter = byDatacenter;
        this.clusterWide = clusterWide;
    }

    /**
     * @param replicationScope the {@code replication_scope} reported by Cassandra
     * @return the parsed replication settings
     * @throws IllegalArgumentException if the scope is not in the expected format
     */
    public static ReplicationScope parse(String replicationScope)
    {
        Matcher scope = SCOPE.matcher(replicationScope);
        if (!scope.matches())
        {
            throw new IllegalArgumentException("Unrecognized replication_scope: " + replicationScope);
        }

        Map<String, String> options = new HashMap<>();
        for (String option : scope.group(1).split(", "))
        {
            int separator = option.indexOf('=');
            if (separator <= 0)
            {
                throw new IllegalArgumentException("Unrecognized replication option '" + option + "' in replication_scope: "
                                                   + replicationScope);
            }
            options.put(option.substring(0, separator), option.substring(separator + 1));
        }

        String strategy = options.remove(CLASS);
        if (strategy == null)
        {
            throw new IllegalArgumentException("No replication class in replication_scope: " + replicationScope);
        }
        // Cassandra reports the fully qualified class name
        String strategyName = strategy.substring(strategy.lastIndexOf('.') + 1);
        if (NETWORK_TOPOLOGY_STRATEGY.equals(strategyName))
        {
            Map<String, ReplicaCounts> byDatacenter = new HashMap<>(options.size());
            options.forEach((datacenter, count) -> byDatacenter.put(datacenter, ReplicaCounts.parse(count, replicationScope)));
            return new ReplicationScope(Collections.unmodifiableMap(byDatacenter), null);
        }
        if (SIMPLE_STRATEGY.equals(strategyName))
        {
            String count = options.get(REPLICATION_FACTOR);
            if (count == null)
            {
                throw new IllegalArgumentException("No replication_factor in replication_scope: " + replicationScope);
            }
            return new ReplicationScope(Collections.emptyMap(), ReplicaCounts.parse(count, replicationScope));
        }
        // Other strategies, such as those of the system keyspaces, never assign witnesses
        return new ReplicationScope(Collections.emptyMap(), null);
    }

    /**
     * Checks the witnesses reported for one token range match the replication settings.
     *
     * @param range the token range being checked
     * @throws IllegalStateException if a datacenter, or for {@code SimpleStrategy} the cluster, reports a different
     *                               number of witnesses than the replication factor assigns to the range
     */
    public void checkWitnesses(ReplicaGroups.RangePlacement range)
    {
        int totalReplicas = 0;
        int totalWitnesses = 0;
        for (Map.Entry<String, List<ReplicaGroups.Replica>> byDc : range.replicasByDatacenter.entrySet())
        {
            int replicas = (int) byDc.getValue().stream().mapToInt(replica -> replica.nodeId).distinct().count();
            int witnesses = (int) byDc.getValue().stream()
                                      .filter(replica -> replica.isTransient)
                                      .mapToInt(replica -> replica.nodeId)
                                      .distinct()
                                      .count();
            if (clusterWide == null)
            {
                ReplicaCounts counts = byDatacenter.get(byDc.getKey());
                int expected = counts == null ? 0 : counts.expectedWitnesses(replicas);
                checkCount(range, "datacenter " + byDc.getKey(), witnesses, expected);
            }
            totalReplicas += replicas;
            totalWitnesses += witnesses;
        }
        if (clusterWide != null)
        {
            checkCount(range, "the cluster", totalWitnesses, clusterWide.expectedWitnesses(totalReplicas));
        }
    }

    private static void checkCount(ReplicaGroups.RangePlacement range, String scope, int reported, int expected)
    {
        if (reported != expected)
        {
            throw new IllegalStateException(String.format(
            "Cassandra reported %d witnesses for range (%s, %s] in %s, but the replication factor assigns %d",
            reported, range.start, range.end, scope, expected));
        }
    }

    /**
     * A replica count, and how many of those replicas are witnesses
     */
    static final class ReplicaCounts
    {
        final int allReplicas;
        final int witnesses;

        private ReplicaCounts(int allReplicas, int witnesses)
        {
            this.allReplicas = allReplicas;
            this.witnesses = witnesses;
        }

        static ReplicaCounts parse(String count, String replicationScope)
        {
            Matcher matcher = REPLICA_COUNT.matcher(count);
            if (!matcher.matches())
            {
                throw new IllegalArgumentException("Unrecognized replica count '" + count + "' in replication_scope: "
                                                   + replicationScope);
            }
            int allReplicas = Integer.parseInt(matcher.group(1));
            int witnesses = matcher.group(2) == null ? 0 : Integer.parseInt(matcher.group(2));
            return new ReplicaCounts(allReplicas, witnesses);
        }

        /**
         * Mirrors how Cassandra assigns witnesses ({@code NetworkTopologyStrategy.DatacenterEndpoints}): the configured
         * number, reduced by however many replicas could not be placed because there are fewer nodes than the
         * replication factor.
         *
         * @param actualReplicas the number of replicas Cassandra placed for the range
         * @return the number of those replicas that must be witnesses
         */
        int expectedWitnesses(int actualReplicas)
        {
            int missingReplicas = Math.max(allReplicas - actualReplicas, 0);
            return Math.max(witnesses - missingReplicas, 0);
        }
    }
}
