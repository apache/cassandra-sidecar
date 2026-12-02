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

package org.apache.cassandra.sidecar.common.request.data;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetbrains.annotations.Nullable;

/**
 * Request payload for a node's {@code upgradesstables} operation. All fields are optional. An empty payload
 * upgrades every non-virtual keyspace, including system keyspaces. This matches {@code nodetool upgradesstables}.
 *
 * <p>Valid JSON:</p>
 * <pre>
 *   {}                                                  // whole node, all keyspaces
 *   { "keyspace": "ks1" }                               // single keyspace, all tables
 *   { "keyspace": "ks1", "tables": ["t1", "t2"] }       // specific tables
 *   { "jobs": 2, "includeAllSSTables": true }           // resource/scope options
 *   { "maxSSTableTimestamp": 1700000000000 }            // only sstables created at or before this time
 * </pre>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class UpgradeSSTablesPayload
{
    private final String keyspace;
    private final List<String> tables;
    private final Integer jobs;
    private final Boolean includeAllSSTables;
    private final Long maxSSTableTimestamp;

    @JsonCreator
    public UpgradeSSTablesPayload(@JsonProperty("keyspace") @Nullable String keyspace,
                                  @JsonProperty("tables") @Nullable List<String> tables,
                                  @JsonProperty("jobs") @Nullable Integer jobs,
                                  @JsonProperty("includeAllSSTables") @Nullable Boolean includeAllSSTables,
                                  @JsonProperty("maxSSTableTimestamp") @Nullable Long maxSSTableTimestamp)
    {
        this.keyspace = keyspace;
        this.tables = tables;
        this.jobs = jobs;
        this.includeAllSSTables = includeAllSSTables;
        this.maxSSTableTimestamp = maxSSTableTimestamp;
    }

    /**
     * @return the keyspace to upgrade, or {@code null} to upgrade all keyspaces on the node
     */
    @Nullable
    @JsonProperty("keyspace")
    public String keyspace()
    {
        return keyspace;
    }

    /**
     * @return the tables to upgrade within {@link #keyspace()}, or {@code null}/empty for all tables
     */
    @Nullable
    @JsonProperty("tables")
    public List<String> tables()
    {
        return tables;
    }

    /**
     * @return the number of sstables to upgrade simultaneously (0 = all compaction threads), or {@code null} for the
     * default
     */
    @Nullable
    @JsonProperty("jobs")
    public Integer jobs()
    {
        return jobs;
    }

    /**
     * @return whether to upgrade sstables already on the current version (nodetool {@code -a}), or {@code null} for the
     * default (false)
     */
    @Nullable
    @JsonProperty("includeAllSSTables")
    public Boolean includeAllSSTables()
    {
        return includeAllSSTables;
    }

    /**
     * @return upgrade only sstables created at or before this time in epoch milliseconds (nodetool {@code -t}), or
     * {@code null} for no limit
     */
    @Nullable
    @JsonProperty("maxSSTableTimestamp")
    public Long maxSSTableTimestamp()
    {
        return maxSSTableTimestamp;
    }

    @Override
    public String toString()
    {
        return "UpgradeSSTablesPayload{keyspace='" + keyspace + "', tables=" + tables
               + ", jobs=" + jobs + ", includeAllSSTables=" + includeAllSSTables
               + ", maxSSTableTimestamp=" + maxSSTableTimestamp + '}';
    }
}
