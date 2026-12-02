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

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.driver.core.KeyspaceMetadata;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.utils.UUIDs;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.util.Modules;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.ext.web.client.WebClient;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.apache.cassandra.sidecar.TestModule;
import org.apache.cassandra.sidecar.cluster.CassandraAdapterDelegate;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;
import org.apache.cassandra.sidecar.common.request.data.UpgradeSSTablesPayload;
import org.apache.cassandra.sidecar.common.response.NodeSettings;
import org.apache.cassandra.sidecar.common.response.OperationalJobResponse;
import org.apache.cassandra.sidecar.common.server.StorageOperations;
import org.apache.cassandra.sidecar.common.server.data.Name;
import org.apache.cassandra.sidecar.concurrent.TaskExecutorPool;
import org.apache.cassandra.sidecar.db.SchemaCache;
import org.apache.cassandra.sidecar.job.OperationalJobTracker;
import org.apache.cassandra.sidecar.job.UpgradeSSTablesJob;
import org.apache.cassandra.sidecar.modules.SidecarModules;
import org.apache.cassandra.sidecar.server.Server;
import org.apache.cassandra.sidecar.utils.InstanceMetadataFetcher;

import static io.netty.handler.codec.http.HttpResponseStatus.ACCEPTED;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static org.apache.cassandra.sidecar.common.data.OperationalJobStatus.FAILED;
import static org.apache.cassandra.sidecar.common.data.OperationalJobStatus.RUNNING;
import static org.apache.cassandra.sidecar.common.data.OperationalJobStatus.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for the {@link UpgradeSSTablesHandler}
 */
@ExtendWith(VertxExtension.class)
class UpgradeSSTablesHandlerTest
{
    static final Logger LOGGER = LoggerFactory.getLogger(UpgradeSSTablesHandlerTest.class);
    private static final String ROUTE = "/api/v1/cassandra/operations/upgradesstables";
    Vertx vertx;
    Server server;
    StorageOperations mockStorageOperations = mock(StorageOperations.class);
    InstanceMetadataFetcher mockMetadataFetcher = mock(InstanceMetadataFetcher.class);
    CassandraAdapterDelegate mockDelegate = mock(CassandraAdapterDelegate.class);
    Metadata mockMetadata = mock(Metadata.class);
    SchemaCache mockSchemaCache = mock(SchemaCache.class);
    UUID nodeId = UUID.randomUUID();
    OperationalJobTracker jobTracker;

    @BeforeEach
    void before() throws Exception
    {
        InstanceMetadata mockInstanceMetadata = mock(InstanceMetadata.class);
        KeyspaceMetadata mockKeyspaceMetadata = mock(KeyspaceMetadata.class);

        when(mockMetadataFetcher.instance(anyString())).thenReturn(mockInstanceMetadata);
        when(mockMetadataFetcher.delegate(anyString())).thenReturn(mockDelegate);
        when(mockInstanceMetadata.delegate()).thenReturn(mockDelegate);
        when(mockDelegate.metadata()).thenReturn(mockMetadata);
        when(mockDelegate.storageOperations()).thenReturn(mockStorageOperations);
        when(mockDelegate.nodeSettings()).thenReturn(NodeSettings.builder().hostId(nodeId).build());
        when(mockMetadata.getKeyspaces()).thenReturn(List.of(mockKeyspaceMetadata));
        when(mockMetadata.getKeyspace("testkeyspace")).thenReturn(mockKeyspaceMetadata);
        when(mockKeyspaceMetadata.getName()).thenReturn("testkeyspace");
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(0);

        AbstractModule testModule = new AbstractModule()
        {
            @Override
            protected void configure()
            {
                bind(StorageOperations.class).toInstance(mockStorageOperations);
                bind(InstanceMetadataFetcher.class).toInstance(mockMetadataFetcher);
                bind(SchemaCache.class).toInstance(mockSchemaCache);
            }
        };

        Injector injector = Guice.createInjector(
        Modules.override(SidecarModules.all())
               .with(Modules.override(new TestModule())
                            .with(new CommonTest.CommonTestModule(mockStorageOperations), testModule)));
        vertx = injector.getInstance(Vertx.class);
        server = injector.getInstance(Server.class);
        jobTracker = injector.getInstance(OperationalJobTracker.class);
        VertxTestContext context = new VertxTestContext();
        server.start()
              .onSuccess(s -> context.completeNow())
              .onFailure(context::failNow);
        context.awaitCompletion(5, TimeUnit.SECONDS);
    }

    @AfterEach
    void after() throws InterruptedException
    {
        CountDownLatch closeLatch = new CountDownLatch(1);
        server.close().onSuccess(res -> closeLatch.countDown());
        if (closeLatch.await(60, TimeUnit.SECONDS))
            LOGGER.info("Close event received before timeout.");
        else
            LOGGER.error("Close event timed out.");
    }

    // verify() cannot sit bare in the async lambda because upgradeSSTables declares checked exceptions
    private void verifyUpgraded(String keyspace, boolean includeAllSSTables, int jobs)
    {
        verifyUpgraded(keyspace, includeAllSSTables, jobs, null);
    }

    private void verifyUpgraded(String keyspace, boolean includeAllSSTables, int jobs, List<String> tables)
    {
        verifyUpgraded(keyspace, includeAllSSTables, null, jobs, tables);
    }

    private void verifyUpgraded(String keyspace, boolean includeAllSSTables, Long maxSSTableTimestamp, int jobs,
                                List<String> tables)
    {
        try
        {
            verify(mockStorageOperations).upgradeSSTables(keyspace, includeAllSSTables, maxSSTableTimestamp, jobs, tables);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    private void verifyNeverUpgraded(String keyspace)
    {
        try
        {
            verify(mockStorageOperations, never()).upgradeSSTables(eq(keyspace), anyBoolean(), any(), anyInt(), any());
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }

    @Test
    void testUpgradeAllKeyspaces(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body).isNotNull();
                  assertThat(body.status()).isEqualTo(SUCCEEDED);
                  verifyUpgraded("testkeyspace", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testVirtualKeyspacesAreSkipped(VertxTestContext context)
    {
        KeyspaceMetadata virtualKeyspace = mock(KeyspaceMetadata.class);
        when(virtualKeyspace.isVirtual()).thenReturn(true);
        when(virtualKeyspace.getName()).thenReturn("system_views");
        KeyspaceMetadata realKeyspace = mock(KeyspaceMetadata.class);
        when(realKeyspace.getName()).thenReturn("testkeyspace");
        when(mockMetadata.getKeyspaces()).thenReturn(List.of(virtualKeyspace, realKeyspace));

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body).isNotNull();
                  assertThat(body.status()).isEqualTo(SUCCEEDED);
                  verifyUpgraded("testkeyspace", false, 2);
                  verifyNeverUpgraded("system_views");
                  context.completeNow();
              }));
    }

    @Test
    void testWholeNodeSweepIncludesNonVirtualSystemKeyspace(VertxTestContext context)
    {
        KeyspaceMetadata systemAuth = mock(KeyspaceMetadata.class);
        when(systemAuth.getName()).thenReturn("system_auth");
        when(mockMetadata.getKeyspaces()).thenReturn(List.of(systemAuth));

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("system_auth", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testUpgradeSingleKeyspace(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body).isNotNull();
                  assertThat(body.status()).isEqualTo(SUCCEEDED);
                  verifyUpgraded("testkeyspace", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testQuotedKeyspaceNameIsAccepted(VertxTestContext context)
    {
        KeyspaceMetadata keyspace = mock(KeyspaceMetadata.class);
        when(keyspace.getName()).thenReturn("MyKs");
        when(mockMetadata.getKeyspace("\"MyKs\"")).thenReturn(keyspace);

        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("\"MyKs\"", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("MyKs", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testUnknownFieldRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer("{\"keysapce\":\"testkeyspace\"}"), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testUppercaseNullRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer("NULL"), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testNonDefaultOptionsPassedToStorageOperations(VertxTestContext context)
    {
        String body = "{\"keyspace\":\"testkeyspace\",\"jobs\":0,\"includeAllSSTables\":true}";
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer(body), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", true, 0);
                  context.completeNow();
              }));
    }

    @Test
    void testLowercaseNullUpgradesAllKeyspaces(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer("null"), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testEmptyObjectUpgradesAllKeyspaces(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer("{}"), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testQuotedTableNameIsNormalized(VertxTestContext context)
    {
        TableMetadata tableMetadata = mock(TableMetadata.class);
        when(tableMetadata.getName()).thenReturn("MixedCase");
        when(mockMetadata.getKeyspace("testkeyspace").getTable("\"MixedCase\"")).thenReturn(tableMetadata);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace",
                                                                    List.of("\"MixedCase\""), null, null, null);
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of("MixedCase"));
                  context.completeNow();
              }));
    }

    @Test
    void testUnquotedTableNameUsesCanonicalName(VertxTestContext context)
    {
        TableMetadata tableMetadata = mock(TableMetadata.class);
        when(tableMetadata.getName()).thenReturn("mytable");
        when(mockMetadata.getKeyspace("testkeyspace").getTable("MyTable")).thenReturn(tableMetadata);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", List.of("MyTable"), null, null, null);
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of("mytable"));
                  context.completeNow();
              }));
    }

    @Test
    void testUnsupportedTableUsesSchemaCache(VertxTestContext context)
    {
        when(mockSchemaCache.getUnsupportedTableSchema(new Name("testkeyspace"), new Name("vector_table"), false))
        .thenReturn("CREATE TABLE testkeyspace.vector_table (id int PRIMARY KEY, v vector<float, 3>)");
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace",
                                                                    List.of("vector_table"), null, null, null);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of("vector_table"));
                  context.completeNow();
              }));
    }

    @Test
    void testQuotedUnsupportedTableUsesUnquotedCacheName(VertxTestContext context)
    {
        when(mockSchemaCache.getUnsupportedTableSchema(new Name("testkeyspace"), new Name("VectorTable"), false))
        .thenReturn("CREATE TABLE testkeyspace.\"VectorTable\" (id int PRIMARY KEY, v vector<float, 3>)");
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace",
                                                                    List.of("\"VectorTable\""), null, null, null);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of("VectorTable"));
                  context.completeNow();
              }));
    }

    @Test
    void testDuplicateTableAliasesUseOneCanonicalName(VertxTestContext context)
    {
        TableMetadata tableMetadata = mock(TableMetadata.class);
        when(tableMetadata.getName()).thenReturn("mytable");
        when(mockMetadata.getKeyspace("testkeyspace").getTable("mytable")).thenReturn(tableMetadata);
        when(mockMetadata.getKeyspace("testkeyspace").getTable("\"mytable\"")).thenReturn(tableMetadata);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace",
                                                                    List.of("mytable", "\"mytable\""), null, null, null);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of("mytable"));
                  context.completeNow();
              }));
    }

    @Test
    void testEmptyTableListUpgradesAllTables(VertxTestContext context)
    {
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", List.of(), null, null, null);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 2, List.of());
                  context.completeNow();
              }));
    }

    @Test
    void testTableNotFound(VertxTestContext context)
    {
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", List.of("missing"), null, null, null);
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(NOT_FOUND.code());
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testKeyspaceNotFound(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("nonexistent", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(NOT_FOUND.code());
                  context.completeNow();
              }));
    }

    @Test
    void testExplicitVirtualKeyspaceRejected(VertxTestContext context)
    {
        KeyspaceMetadata virtualKeyspace = mock(KeyspaceMetadata.class);
        when(virtualKeyspace.getName()).thenReturn("system_views");
        when(virtualKeyspace.isVirtual()).thenReturn(true);
        when(mockMetadata.getKeyspace("system_views")).thenReturn(virtualKeyspace);

        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("system_views", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  assertThat(response.bodyAsString()).contains("Keyspace 'system_views' is virtual");
                  verifyNeverUpgraded("system_views");
                  context.completeNow();
              }));
    }

    @Test
    void testNamedSystemKeyspaceAccepted(VertxTestContext context)
    {
        KeyspaceMetadata systemAuth = mock(KeyspaceMetadata.class);
        when(systemAuth.getName()).thenReturn("system_auth");
        when(mockMetadata.getKeyspace("system_auth")).thenReturn(systemAuth);

        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("system_auth", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body.status()).isEqualTo(SUCCEEDED);
                  verifyUpgraded("system_auth", false, 2);
                  context.completeNow();
              }));
    }

    @Test
    void testInvalidKeyspaceNameRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("bad-keyspace", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  verifyNeverUpgraded("bad-keyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testEmptyKeyspaceRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("", null, null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testNullTableRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendBuffer(Buffer.buffer("{\"keyspace\":\"testkeyspace\",\"tables\":[null]}"), context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  assertThat(response.bodyAsString()).contains("'tables' must not contain null entries");
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testInvalidTableNameRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", List.of("bad-table!"), null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testNegativeJobsRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(null, null, -1, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  context.completeNow();
              }));
    }

    @Test
    void testMaxSSTableTimestampPassedThrough(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload("testkeyspace", null, null, null, 1700000000000L);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  verifyUpgraded("testkeyspace", false, 1700000000000L, 2, null);
                  context.completeNow();
              }));
    }

    @Test
    void testNegativeMaxSSTableTimestampRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(null, null, null, null, -1L);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  assertThat(response.bodyAsString()).contains("maxSSTableTimestamp");
                  verifyNeverUpgraded("testkeyspace");
                  context.completeNow();
              }));
    }

    @Test
    void testTablesWithoutKeyspaceRejected(VertxTestContext context)
    {
        WebClient client = WebClient.create(vertx);
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(null, List.of("t1"), null, null, null);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .putHeader("Content-Type", "application/json")
              .sendJson(payload, context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(BAD_REQUEST.code());
                  context.completeNow();
              }));
    }

    @Test
    void testLongRunningReturnsAccepted(VertxTestContext context) throws Exception
    {
        CountDownLatch releaseUpgrade = new CountDownLatch(1);
        doAnswer(invocation -> {
            assertThat(releaseUpgrade.await(15, TimeUnit.SECONDS)).isTrue();
            return 0;
        })
        .when(mockStorageOperations).upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any());

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(ACCEPTED.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body).isNotNull();
                  assertThat(body.status()).isEqualTo(RUNNING);
                  String statusRoute = "/api/v1/cassandra/operational-jobs/" + body.jobId();
                  client.get(server.actualPort(), "127.0.0.1", statusRoute)
                        .send(context.succeeding(statusResponse -> {
                            releaseUpgrade.countDown();
                            assertThat(statusResponse.statusCode()).isEqualTo(ACCEPTED.code());
                            context.completeNow();
                        }));
              }));
    }

    @Test
    void testRequestReturnsConflictForTrackedJob(VertxTestContext context)
    {
        UpgradeSSTablesJob runningJob = new UpgradeSSTablesJob(UUIDs.timeBased(), nodeId, mockStorageOperations,
                                                               mock(TaskExecutorPool.class), List.of("testkeyspace"),
                                                               null, 2, false, null);
        jobTracker.computeIfAbsent(runningJob.jobId(), ignored -> runningJob);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(409);
                  context.completeNow();
              }));
    }

    @Test
    void testFailedWhenStatusNonZero(VertxTestContext context) throws Exception
    {
        when(mockStorageOperations.upgradeSSTables(anyString(), anyBoolean(), any(), anyInt(), any())).thenReturn(1);

        WebClient client = WebClient.create(vertx);
        client.put(server.actualPort(), "127.0.0.1", ROUTE)
              .send(context.succeeding(response -> {
                  assertThat(response.statusCode()).isEqualTo(OK.code());
                  OperationalJobResponse body = response.bodyAsJson(OperationalJobResponse.class);
                  assertThat(body).isNotNull();
                  assertThat(body.status()).isEqualTo(FAILED);
                  context.completeNow();
              }));
    }
}
