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

package org.apache.cassandra.sidecar.handlers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import com.datastax.driver.core.KeyspaceMetadata;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.utils.UUIDs;
import com.google.inject.Inject;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.auth.authorization.Authorization;
import io.vertx.ext.web.RoutingContext;
import org.apache.cassandra.sidecar.acl.authorization.BasicPermissions;
import org.apache.cassandra.sidecar.cluster.CassandraAdapterDelegate;
import org.apache.cassandra.sidecar.common.request.data.UpgradeSSTablesPayload;
import org.apache.cassandra.sidecar.common.server.StorageOperations;
import org.apache.cassandra.sidecar.common.server.data.Name;
import org.apache.cassandra.sidecar.concurrent.ExecutorPools;
import org.apache.cassandra.sidecar.config.ServiceConfiguration;
import org.apache.cassandra.sidecar.db.SchemaCache;
import org.apache.cassandra.sidecar.handlers.data.UpgradeSSTablesRequestParam;
import org.apache.cassandra.sidecar.job.OperationalJobManager;
import org.apache.cassandra.sidecar.job.UpgradeSSTablesJob;
import org.apache.cassandra.sidecar.utils.CassandraInputValidator;
import org.apache.cassandra.sidecar.utils.InstanceMetadataFetcher;
import org.apache.cassandra.sidecar.utils.MetadataUtils;
import org.apache.cassandra.sidecar.utils.OperationalJobUtils;
import org.jetbrains.annotations.NotNull;

import static org.apache.cassandra.sidecar.utils.HttpExceptions.wrapHttpException;

/**
 * Provides REST API for asynchronously running {@code nodetool upgradesstables} on the corresponding Cassandra node.
 * The keyspace is optional. An absent keyspace upgrades all non-virtual keyspaces, including system keyspaces.
 */
public class UpgradeSSTablesHandler extends AbstractHandler<UpgradeSSTablesRequestParam> implements AccessProtected
{
    // nodetool's default -j value
    private static final int DEFAULT_JOBS = 2;

    private final OperationalJobManager jobManager;
    private final ServiceConfiguration config;
    private final SchemaCache schemaCache;

    /**
     * Constructs a handler with the provided {@code metadataFetcher}
     *
     * @param metadataFetcher      the interface to retrieve instance metadata
     * @param executorPools        the executor pools for blocking executions
     * @param serviceConfiguration configuration object holding config details of Sidecar
     * @param validator            a validator instance to validate Cassandra-specific input
     * @param jobManager           manager for long-running operational jobs
     * @param schemaCache          cache of table schemas the driver cannot parse
     */
    @Inject
    protected UpgradeSSTablesHandler(InstanceMetadataFetcher metadataFetcher,
                                     ExecutorPools executorPools,
                                     ServiceConfiguration serviceConfiguration,
                                     CassandraInputValidator validator,
                                     OperationalJobManager jobManager,
                                     SchemaCache schemaCache)
    {
        super(metadataFetcher, executorPools, validator);
        this.jobManager = jobManager;
        this.config = serviceConfiguration;
        this.schemaCache = schemaCache;
    }

    @Override
    public Set<Authorization> requiredAuthorizations()
    {
        return Collections.singleton(BasicPermissions.UPGRADE_SSTABLES.toAuthorization());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected UpgradeSSTablesRequestParam extractParamsOrThrow(RoutingContext context)
    {
        String body = context.body().asString();
        UpgradeSSTablesPayload payload = null;
        if (body != null && !body.trim().isEmpty())
        {
            try
            {
                payload = Json.decodeValue(body, UpgradeSSTablesPayload.class);
            }
            catch (DecodeException e)
            {
                throw wrapHttpException(HttpResponseStatus.BAD_REQUEST, "Invalid request payload", e);
            }
        }

        String keyspace = payload == null ? null : payload.keyspace();
        List<String> tables = payload == null ? null : payload.tables();
        int jobs = (payload == null || payload.jobs() == null) ? DEFAULT_JOBS : payload.jobs();
        boolean includeAllSSTables = payload != null && Boolean.TRUE.equals(payload.includeAllSSTables());
        Long maxSSTableTimestamp = payload == null ? null : payload.maxSSTableTimestamp();

        if (jobs < 0)
        {
            throw wrapHttpException(HttpResponseStatus.BAD_REQUEST, "'jobs' must be a non-negative integer");
        }
        if (maxSSTableTimestamp != null && maxSSTableTimestamp < 0)
        {
            throw wrapHttpException(HttpResponseStatus.BAD_REQUEST,
                                    "'maxSSTableTimestamp' must be a non-negative integer");
        }
        if (keyspace == null && tables != null && !tables.isEmpty())
        {
            throw wrapHttpException(HttpResponseStatus.BAD_REQUEST,
                                    "'tables' can only be specified together with a 'keyspace'");
        }
        if (tables != null)
        {
            for (String table : tables)
            {
                if (table == null)
                {
                    throw wrapHttpException(HttpResponseStatus.BAD_REQUEST, "'tables' must not contain null entries");
                }
                validator.validateTableName(table);
            }
        }
        return UpgradeSSTablesRequestParam.from(keyspace, tables, jobs, includeAllSSTables, maxSSTableTimestamp);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    protected void handleInternal(RoutingContext context,
                                  HttpServerRequest httpRequest,
                                  @NotNull String host,
                                  SocketAddress remoteAddress,
                                  UpgradeSSTablesRequestParam param)
    {
        executorPools.service()
                     .executeBlocking(() -> buildJob(host, param), false)
                     .map(job -> {
                         submitJob(context, job);
                         return job;
                     })
                     .onFailure(cause -> processFailure(cause, context, host, remoteAddress, param));
    }

    private UpgradeSSTablesJob buildJob(String host, UpgradeSSTablesRequestParam param)
    {
        CassandraAdapterDelegate delegate = metadataFetcher.delegate(host);
        StorageOperations operations = delegate.storageOperations();
        UUID nodeId = delegate.nodeSettings().hostId();
        Metadata metadata = delegate.metadata();
        List<String> targetKeyspaces;
        List<String> targetTables = param.tables();
        String requestedKeyspace = param.keyspace();
        if (requestedKeyspace != null)
        {
            Name keyspaceName = validator.validateKeyspaceNameFormat(requestedKeyspace);
            KeyspaceMetadata ksMetadata = MetadataUtils.keyspace(metadata, keyspaceName);
            if (ksMetadata == null)
            {
                throw wrapHttpException(HttpResponseStatus.NOT_FOUND,
                                        "Keyspace '" + requestedKeyspace + "' does not exist");
            }
            if (ksMetadata.isVirtual())
            {
                throw wrapHttpException(HttpResponseStatus.BAD_REQUEST,
                                        "Keyspace '" + ksMetadata.getName() + "' is virtual");
            }
            targetKeyspaces = Collections.singletonList(ksMetadata.getName());
            if (targetTables != null)
            {
                Set<String> canonicalTables = new LinkedHashSet<>(targetTables.size());
                for (String table : targetTables)
                {
                    canonicalTables.add(resolveTableName(ksMetadata, table));
                }
                targetTables = new ArrayList<>(canonicalTables);
            }
        }
        else
        {
            targetKeyspaces = metadata.getKeyspaces()
                                      .stream()
                                      .filter(keyspace -> !keyspace.isVirtual())
                                      .map(KeyspaceMetadata::getName)
                                      .collect(Collectors.toList());
        }

        return new UpgradeSSTablesJob(UUIDs.timeBased(), nodeId, operations, executorPools.internal(), targetKeyspaces,
                                     targetTables, param.jobs(), param.includeAllSSTables(),
                                     param.maxSSTableTimestamp());
    }

    private String resolveTableName(KeyspaceMetadata keyspaceMetadata, String table)
    {
        Name tableName = new Name(table);
        TableMetadata tableMetadata = MetadataUtils.table(keyspaceMetadata, tableName);
        if (tableMetadata != null)
        {
            return tableMetadata.getName();
        }

        Name unquotedTableName = new Name(tableName.name());
        if (schemaCache.getUnsupportedTableSchema(new Name(keyspaceMetadata.getName()), unquotedTableName, false) != null)
        {
            return unquotedTableName.name();
        }

        throw wrapHttpException(HttpResponseStatus.NOT_FOUND,
                                "Table '" + table + "' does not exist in keyspace '" + keyspaceMetadata.getName() + "'");
    }

    private void submitJob(RoutingContext context, UpgradeSSTablesJob job)
    {
        jobManager.trySubmitJob(job,
                                (completedJob, exception) ->
                                OperationalJobUtils.sendStatusBasedResponse(context, completedJob, exception),
                                executorPools.service(),
                                config.operationalJobExecutionMaxWaitTime());
    }
}
