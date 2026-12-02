/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.sidecar.routes;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import io.netty.handler.codec.http.HttpResponseStatus;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.HttpResponse;
import io.vertx.ext.web.codec.BodyCodec;
import org.apache.cassandra.sidecar.common.data.OperationalJobStatus;
import org.apache.cassandra.sidecar.common.request.data.UpgradeSSTablesPayload;
import org.apache.cassandra.sidecar.common.response.OperationalJobResponse;
import org.apache.cassandra.sidecar.testing.QualifiedName;
import org.apache.cassandra.sidecar.testing.SharedClusterSidecarIntegrationTestBase;
import org.apache.cassandra.testing.TestUtils;

import static org.apache.cassandra.testing.TestUtils.DC1_RF1;
import static org.apache.cassandra.testing.TestUtils.TEST_KEYSPACE;
import static org.apache.cassandra.testing.TestUtils.TEST_TABLE_PREFIX;
import static org.apache.cassandra.testing.utils.AssertionUtils.getBlocking;
import static org.apache.cassandra.testing.utils.AssertionUtils.loopAssert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Integration tests for the {@code upgradesstables} operation endpoint.
 */
class UpgradeSSTablesIntegrationTest extends SharedClusterSidecarIntegrationTestBase
{
    private static final String ROUTE = "/api/v1/cassandra/operations/upgradesstables";
    private static final String CREATE_STMT = "CREATE TABLE %s (id int PRIMARY KEY, value text);";
    private static final String INSERT_STMT = "INSERT INTO %s (id, value) VALUES (%d, 'value-%d');";
    private static final int NUM_ROWS = 100;

    static final QualifiedName UPGRADE_TABLE = TestUtils.uniqueTestTableFullName(TEST_KEYSPACE, TEST_TABLE_PREFIX);

    @Override
    protected void initializeSchemaForTest()
    {
        // upgradesstables is node-local, and the default test cluster is a single node
        createTestKeyspace(TEST_KEYSPACE, DC1_RF1);
        createTestTable(UPGRADE_TABLE, CREATE_STMT);
        IntStream.rangeClosed(1, NUM_ROWS)
                 .mapToObj(i -> String.format(INSERT_STMT, UPGRADE_TABLE, i, i))
                 .forEach(cluster::schemaChangeIgnoringStoppedInstances);
        // flush so on-disk sstables exist to upgrade
        cluster.stream().forEach(node -> node.flush(TEST_KEYSPACE));
    }

    @Test
    void upgradeSingleKeyspace()
    {
        Set<String> before = dataFiles();
        // includeAllSSTables=true forces a rewrite even though freshly-written sstables are already current-version
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(TEST_KEYSPACE,
                                                                   List.of(UPGRADE_TABLE.table()),
                                                                   null, true, null);
        runUpgrade(JsonObject.mapFrom(payload));
        assertRewritten(before);
    }

    @Test
    void upgradeWithMaxSSTableTimestamp()
    {
        Set<String> before = dataFiles();
        long beforeOldestSSTable = dataFilePaths().stream()
                                                  .mapToLong(path -> path.toFile().lastModified())
                                                  .min()
                                                  .getAsLong() - 1;
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(TEST_KEYSPACE,
                                                                   List.of(UPGRADE_TABLE.table()),
                                                                   null, true, beforeOldestSSTable);
        runUpgrade(JsonObject.mapFrom(payload));
        assertThat(dataFiles()).isEqualTo(before);
    }

    @Test
    void upgradeAllKeyspaces()
    {
        Set<String> before = dataFiles();
        UpgradeSSTablesPayload payload = new UpgradeSSTablesPayload(null, null, null, true, null);
        runUpgrade(JsonObject.mapFrom(payload));
        assertRewritten(before);
    }

    private void runUpgrade(JsonObject payload)
    {
        OperationalJobResponse response =
        getBlocking(trustedClient().put(serverWrapper.serverPort, "localhost", ROUTE)
                                   .as(BodyCodec.json(OperationalJobResponse.class))
                                   .sendJson(payload))
        .body();

        assertThat(response).isNotNull();
        assertThat(response.jobId()).isNotNull();
        pollStatusForState(response.jobId().toString());
    }

    private void assertRewritten(Set<String> before)
    {
        assertThat(before).isNotEmpty();
        loopAssert(30, 500, () -> assertThat(dataFiles()).isNotEmpty().doesNotContainAnyElementsOf(before));
    }

    private Set<String> dataFiles()
    {
        return dataFilePaths().stream()
                              .map(path -> path.getFileName().toString())
                              .collect(Collectors.toSet());
    }

    private List<Path> dataFilePaths()
    {
        String tableDirPrefix = UPGRADE_TABLE.table() + "-";
        String[] dataDirectories = (String[]) cluster.get(1).config().get("data_file_directories");
        List<Path> result = new ArrayList<>();
        for (String dataDirectory : dataDirectories)
        {
            Path keyspaceDir = Paths.get(dataDirectory, UPGRADE_TABLE.keyspace());
            if (!Files.isDirectory(keyspaceDir))
            {
                continue;
            }
            try (Stream<Path> paths = Files.walk(keyspaceDir, 2))
            {
                paths.filter(path -> path.getFileName().toString().endsWith("-Data.db"))
                     .filter(path -> path.getParent().getFileName().toString().startsWith(tableDirPrefix))
                     .forEach(result::add);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        return result;
    }

    private void pollStatusForState(String uuid)
    {
        String status = "/api/v1/cassandra/operational-jobs/" + uuid;
        loopAssert(60, 500, () -> {
            HttpResponse<Buffer> resp = getBlocking(trustedClient().get(serverWrapper.serverPort, "localhost", status)
                                                                   .send());
            logger.info("Upgradesstables status response code={} body={}", resp.statusCode(), resp.bodyAsString());
            if (resp.statusCode() == HttpResponseStatus.OK.code())
            {
                OperationalJobResponse jobStatus = resp.bodyAsJson(OperationalJobResponse.class);
                assertThat(jobStatus.jobId()).isEqualTo(UUID.fromString(uuid));
                assertThat(jobStatus.status()).isEqualTo(OperationalJobStatus.SUCCEEDED);
                assertThat(jobStatus.operation()).isEqualTo("upgradesstables");
            }
            else
            {
                assertThat(resp.statusCode()).isEqualTo(HttpResponseStatus.ACCEPTED.code());
                fail("upgradesstables is still in progress");
            }
        });
    }
}
