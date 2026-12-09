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

package org.apache.cassandra.sidecar.job.restart;

import java.util.UUID;

import org.apache.cassandra.sidecar.common.response.RingResponse;
import org.apache.cassandra.sidecar.common.response.data.RingEntry;

/**
 * Pluggable health check strategy for determining whether it is safe to take down a Cassandra node.
 *
 * <p>A check reads one ring snapshot, so it only sees nodes that are already down. It does not flag nodes
 * that are taken down at the same time. Callers must not take down potential co-replicas concurrently.
 */
public interface RingHealthChecker
{
    /**
     * Determines whether a cluster is healthy enough to take down the given node.
     *
     * @param ring        the current ring state
     * @param localNodeId the host ID of the node to take down
     * @return true if it is safe to take down the node, false otherwise
     */
    boolean isHealthy(RingResponse ring, UUID localNodeId);

    static RingEntry findEntry(RingResponse ring, UUID nodeId)
    {
        String id = nodeId.toString();
        for (RingEntry entry : ring)
        {
            if (id.equals(entry.hostId()))
            {
                return entry;
            }
        }
        return null;
    }

    static boolean isUpAndNormal(RingEntry entry)
    {
        return "Up".equalsIgnoreCase(entry.status()) && "Normal".equalsIgnoreCase(entry.state());
    }
}
