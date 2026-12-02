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

package org.apache.cassandra.sidecar.handlers.data;

import java.util.List;

import org.jetbrains.annotations.Nullable;

/**
 * Holder for the parsed {@link org.apache.cassandra.sidecar.handlers.UpgradeSSTablesHandler} request parameters.
 * The {@code keyspace} is nullable; when absent, the handler resolves the full set of keyspaces on the node.
 */
public class UpgradeSSTablesRequestParam
{
    private final String keyspace;
    private final List<String> tables;
    private final int jobs;
    private final boolean includeAllSSTables;
    private final Long maxSSTableTimestamp;

    private UpgradeSSTablesRequestParam(@Nullable String keyspace, @Nullable List<String> tables,
                                        int jobs, boolean includeAllSSTables, @Nullable Long maxSSTableTimestamp)
    {
        this.keyspace = keyspace;
        this.tables = tables;
        this.jobs = jobs;
        this.includeAllSSTables = includeAllSSTables;
        this.maxSSTableTimestamp = maxSSTableTimestamp;
    }

    public static UpgradeSSTablesRequestParam from(@Nullable String keyspace, @Nullable List<String> tables,
                                                   int jobs, boolean includeAllSSTables,
                                                   @Nullable Long maxSSTableTimestamp)
    {
        return new UpgradeSSTablesRequestParam(keyspace, tables, jobs, includeAllSSTables, maxSSTableTimestamp);
    }

    /**
     * @return the requested keyspace, or {@code null} to upgrade all keyspaces on the node
     */
    @Nullable
    public String keyspace()
    {
        return keyspace;
    }

    /**
     * @return the requested tables, or {@code null}/empty for all tables in the keyspace
     */
    @Nullable
    public List<String> tables()
    {
        return tables;
    }

    /**
     * @return the number of sstables to upgrade simultaneously (0 = all compaction threads)
     */
    public int jobs()
    {
        return jobs;
    }

    /**
     * @return whether to upgrade sstables already on the current version (nodetool {@code -a})
     */
    public boolean includeAllSSTables()
    {
        return includeAllSSTables;
    }

    /**
     * @return upgrade only sstables created at or before this time in epoch milliseconds (nodetool {@code -t}), or
     * {@code null} for no limit
     */
    @Nullable
    public Long maxSSTableTimestamp()
    {
        return maxSSTableTimestamp;
    }

    @Override
    public String toString()
    {
        return "UpgradeSSTablesRequestParam{keyspace='" + keyspace + "', tables=" + tables
               + ", jobs=" + jobs + ", includeAllSSTables=" + includeAllSSTables
               + ", maxSSTableTimestamp=" + maxSSTableTimestamp + '}';
    }
}
