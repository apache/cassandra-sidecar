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

package org.apache.cassandra.sidecar.common.request;

import io.netty.handler.codec.http.HttpMethod;
import org.apache.cassandra.sidecar.common.ApiEndpointsV1;
import org.apache.cassandra.sidecar.common.request.data.UpgradeSSTablesPayload;
import org.apache.cassandra.sidecar.common.response.OperationalJobResponse;
import org.jetbrains.annotations.Nullable;

/**
 * Represents a request to run {@code nodetool upgradesstables} on a node.
 */
public class UpgradeSSTablesRequest extends JsonRequest<OperationalJobResponse>
{
    private final UpgradeSSTablesPayload payload;

    /**
     * Constructs a request to run upgradesstables on a node.
     *
     * @param payload the request options. {@code null} upgrades every non-virtual keyspace, including system keyspaces.
     */
    public UpgradeSSTablesRequest(@Nullable UpgradeSSTablesPayload payload)
    {
        super(ApiEndpointsV1.UPGRADE_SSTABLES_ROUTE);
        this.payload = payload;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public HttpMethod method()
    {
        return HttpMethod.PUT;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Object requestBody()
    {
        return payload;
    }
}
