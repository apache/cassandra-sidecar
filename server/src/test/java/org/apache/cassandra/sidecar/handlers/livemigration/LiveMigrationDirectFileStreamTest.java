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

package org.apache.cassandra.sidecar.handlers.livemigration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.util.Modules;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import org.apache.cassandra.sidecar.HelperTestModules;
import org.apache.cassandra.sidecar.TestModule;
import org.apache.cassandra.sidecar.cluster.InstancesMetadata;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;
import org.apache.cassandra.sidecar.config.LiveMigrationConfiguration;
import org.apache.cassandra.sidecar.config.SidecarConfiguration;
import org.apache.cassandra.sidecar.config.yaml.LiveMigrationConfigurationImpl;
import org.apache.cassandra.sidecar.config.yaml.SidecarConfigurationImpl;
import org.apache.cassandra.sidecar.livemigration.LiveMigrationStatusTracker;
import org.apache.cassandra.sidecar.modules.SidecarModules;
import org.apache.cassandra.sidecar.server.Server;
import org.apache.cassandra.sidecar.utils.DigestAlgorithm;
import org.apache.cassandra.sidecar.utils.DirectIoBufferPool;
import org.apache.cassandra.sidecar.utils.JdkMd5DigestProvider;

import static org.apache.cassandra.sidecar.handlers.livemigration.InstanceMetadataTestUtil.LIVE_MIGRATION_DATA_FILE_DIR_PATH;
import static org.apache.cassandra.sidecar.handlers.livemigration.InstanceMetadataTestUtil.getInstanceMetadata;
import static org.apache.cassandra.sidecar.utils.TestFileUtils.prepareTestFile;
import static org.apache.cassandra.testing.utils.AssertionUtils.loopAssert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises the live-migration file route with Direct I/O streaming
 * ({@link org.apache.cassandra.sidecar.config.LiveMigrationConfiguration#directIoStreamingEnabled()}) enabled,
 * including a slow-client scenario that validates backpressure.
 *
 * <p>Note: some filesystems do not support Direct I/O (for example {@code tmpfs}). When Direct I/O cannot be used,
 * {@link LiveMigrationDirectFileStreamHandler} transparently falls back to the standard streaming path, so these
 * tests assert end-to-end correctness (which must hold on either path) rather than which path served the bytes.
 */
@ExtendWith(VertxExtension.class)
class LiveMigrationDirectFileStreamTest
{
    private static final Logger LOGGER = LoggerFactory.getLogger(LiveMigrationDirectFileStreamTest.class);

    private static final int SOURCE_ID = 1000210;
    private static final String SOURCE_IP = "127.0.0.1";
    private static final String DESTINATION_IP = "127.0.0.2";
    private static final int CHUNK_SIZE = 64 * 1024;
    // Stateless factory, safe to share across tests. Each digest still needs its own algorithm instance.
    private static final JdkMd5DigestProvider MD5_PROVIDER = new JdkMd5DigestProvider();

    private final Vertx vertx = Vertx.vertx();
    @TempDir
    Path tempDir;
    Server server;
    List<String> sourceDataDirs;
    private Injector injector;

    @BeforeEach
    void setup() throws InterruptedException
    {
        InstanceMetadata sourceMeta = getInstanceMetadata(SOURCE_IP, SOURCE_ID, tempDir);
        sourceDataDirs = sourceMeta.dataDirs();
        InstanceMetadata destinationMeta = getInstanceMetadata(DESTINATION_IP, SOURCE_ID + 1, tempDir);

        DirectIoTestModule module = new DirectIoTestModule(Arrays.asList(sourceMeta, destinationMeta), SOURCE_IP, DESTINATION_IP);
        injector = Guice.createInjector(Modules.override(SidecarModules.all())
                                               .with(Modules.override(new TestModule()).with(module)));

        server = injector.getInstance(Server.class);
        VertxTestContext context = new VertxTestContext();
        server.start().onSuccess(s -> context.completeNow()).onFailure(context::failNow);
        context.awaitCompletion(15, TimeUnit.SECONDS);
    }

    @AfterEach
    void tearDown() throws InterruptedException
    {
        CountDownLatch closeLatch = new CountDownLatch(1);
        server.close().onSuccess(res -> closeLatch.countDown());
        assertThat(closeLatch.await(60, TimeUnit.SECONDS)).isTrue();
        vertx.close();
    }

    @ParameterizedTest(name = "fileSize={0} bytes")
    @ValueSource(ints = {
    1,                        // smaller than one chunk
    CHUNK_SIZE - 1,           // just below one chunk
    CHUNK_SIZE,               // exactly one chunk
    CHUNK_SIZE + 1,           // one byte into a second chunk
    3 * CHUNK_SIZE + 100      // several chunks, partial last chunk
    })
    void testDirectIoStreamingServesTheWholeFile(int fileSize, VertxTestContext context) throws IOException
    {
        byte[] content = writeDataFile("ks/tb-1234/ks-tb-1234-Data.db", fileSize);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/ks-tb-1234-Data.db";

        HttpClient client = vertx.createHttpClient();
        client.request(new RequestOptions().setMethod(HttpMethod.GET).setHost(SOURCE_IP)
                                           .setPort(server.actualPort()).setURI(route))
              .compose(req -> req.send())
              .onFailure(context::failNow)
              .onSuccess(resp -> {
                  Buffer received = Buffer.buffer();
                  resp.handler(received::appendBuffer);
                  resp.endHandler(v -> context.verify(() -> {
                      assertThat(resp.statusCode()).isEqualTo(HttpResponseStatus.OK.code());
                      assertThat(resp.getHeader(HttpHeaderNames.CONTENT_LENGTH.toString()))
                      .isEqualTo(String.valueOf(content.length));
                      assertThat(received.getBytes()).isEqualTo(content);
                      client.close();
                      assertDigestMatchesSourceFile(route, received.getBytes(), context);
                  }));
                  resp.exceptionHandler(context::failNow);
              });
    }

    @Test
    void testDeliversWholeFileToASlowClientWithBackpressure(VertxTestContext context) throws IOException
    {
        // A file large enough to span many chunks and the socket buffers, so a slow reader forces the server to
        // pace itself. Correct, complete delivery proves the read/write loop honours backpressure end-to-end.
        byte[] content = writeDataFile("ks/tb-1234/big-Data.db", 2 * 1024 * 1024);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/big-Data.db";

        AtomicLong receivedBytes = new AtomicLong();
        AtomicInteger reads = new AtomicInteger();

        HttpClient client = vertx.createHttpClient();
        client.request(new RequestOptions().setMethod(HttpMethod.GET).setHost(SOURCE_IP)
                                           .setPort(server.actualPort()).setURI(route))
              .compose(req -> req.send())
              .onFailure(context::failNow)
              .onSuccess(resp -> {
                  Buffer received = Buffer.buffer();
                  // Drain slowly: pause after every chunk and resume after a short delay to simulate a slow client.
                  resp.pause();
                  resp.handler(chunk -> {
                      received.appendBuffer(chunk);
                      receivedBytes.addAndGet(chunk.length());
                      reads.incrementAndGet();
                      resp.pause();
                      vertx.setTimer(2, t -> resp.resume());
                  });
                  resp.endHandler(v -> context.verify(() -> {
                      assertThat(resp.statusCode()).isEqualTo(HttpResponseStatus.OK.code());
                      assertThat(receivedBytes.get()).isEqualTo(content.length);
                      assertThat(received.getBytes()).isEqualTo(content);
                      // Sanity check that the slow reader really received the payload in multiple reads.
                      assertThat(reads.get()).isGreaterThan(1);
                      LOGGER.info("Slow client received {} bytes across {} reads", receivedBytes.get(), reads.get());
                      client.close();
                      assertDigestMatchesSourceFile(route, received.getBytes(), context);
                  }));
                  resp.exceptionHandler(context::failNow);
                  resp.resume();
              });
    }

    @Test
    void testRangeRequestsAreServedByStandardStreamingNotDirectIo(VertxTestContext context) throws IOException
    {
        byte[] content = writeDataFile("ks/tb-1234/ks-tb-1234-Data.db", 512 * 1024);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/ks-tb-1234-Data.db";
        DirectIoBufferPool bufferPool = injector.getInstance(DirectIoBufferPool.class);

        fetch(route, "bytes=1000-4999")
        .onFailure(context::failNow)
        .onSuccess(response -> context.verify(() -> {
            assertThat(response.status).isEqualTo(HttpResponseStatus.PARTIAL_CONTENT.code());
            assertThat(response.body.getBytes()).isEqualTo(Arrays.copyOfRange(content, 1000, 5000));
            // The Direct I/O reader (and with it the pooled buffer) must never be involved in a range request
            verify(bufferPool, never()).allocate(anyInt(), anyInt());
            context.completeNow();
        }));
    }

    @Test
    void testDisabledDirectIoStreamingIsServedByStandardStreaming(VertxTestContext context) throws IOException
    {
        byte[] content = writeDataFile("ks/tb-1234/ks-tb-1234-Data.db", 512 * 1024);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/ks-tb-1234-Data.db";
        DirectIoBufferPool bufferPool = injector.getInstance(DirectIoBufferPool.class);
        LiveMigrationConfiguration liveMigrationConfig =
        injector.getInstance(SidecarConfiguration.class).liveMigrationConfiguration();
        doReturn(false).when(liveMigrationConfig).directIoStreamingEnabled();

        fetch(route, null)
        .onFailure(context::failNow)
        .onSuccess(response -> context.verify(() -> {
            assertThat(response.status).isEqualTo(HttpResponseStatus.OK.code());
            assertThat(response.body.getBytes()).isEqualTo(content);
            verify(bufferPool, never()).allocate(anyInt(), anyInt());
            context.completeNow();
        }));
    }

    @Test
    void testEmptyFileIsRejectedLikeStandardStreamingAndReleasesTheBuffer(VertxTestContext context) throws IOException
    {
        Path dir = Path.of(sourceDataDirs.get(0), "ks/tb-1234");
        Files.createDirectories(dir);
        Files.write(dir.resolve("ks-tb-1234-Empty.db"), new byte[0]);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/ks-tb-1234-Empty.db";

        fetch(route, null)
        .onFailure(context::failNow)
        .onSuccess(response -> context.verify(() -> {
            // The Direct I/O handler hands empty files to the standard path, which answers 416
            assertThat(response.status).isEqualTo(HttpResponseStatus.REQUESTED_RANGE_NOT_SATISFIABLE.code());
            // ... and the buffer the reader took before noticing the file was empty has gone back to the pool
            completeOnceBuffersReturnedToPool(context);
        }));
    }

    @Test
    void testReleasesTheBufferWhenTheClientDisconnectsMidDownload() throws Exception
    {
        // Much larger than the socket buffers, so the server is still mid-stream when the client goes away
        writeDataFile("ks/tb-1234/huge-Data.db", 32 * 1024 * 1024);
        String route = LIVE_MIGRATION_DATA_FILE_DIR_PATH + "/0/ks/tb-1234/huge-Data.db";
        DirectIoBufferPool bufferPool = injector.getInstance(DirectIoBufferPool.class);

        HttpClient client = vertx.createHttpClient();
        try
        {
            // Read the first chunk, then stop reading so that the server blocks on its next write
            CompletableFuture<Void> firstChunk = new CompletableFuture<>();
            client.request(new RequestOptions().setMethod(HttpMethod.GET).setHost(SOURCE_IP)
                                               .setPort(server.actualPort()).setURI(route))
                  .compose(HttpClientRequest::send)
                  .onFailure(firstChunk::completeExceptionally)
                  .onSuccess(response -> {
                      response.handler(chunk -> {
                          response.pause();
                          firstChunk.complete(null);
                      });
                      response.exceptionHandler(ignored -> { });
                  });
            firstChunk.get(30, TimeUnit.SECONDS);

            // Without Direct I/O (e.g. tmpfs) the standard path serves the file and there is no buffer to track
            assumeThat(mockingDetails(bufferPool).getInvocations()
                                                 .stream()
                                                 .anyMatch(i -> i.getMethod().getName().equals("allocate")))
            .as("Direct I/O is supported on the test filesystem")
            .isTrue();
            assertThat(bufferPool.activeAllocations()).as("buffer held while streaming").isPositive();

            client.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);

            // The failed write must end the stream and close the reader, returning the buffer to the pool
            loopAssert(10, 50, () -> assertThat(bufferPool.activeAllocations())
                                     .as("buffer returned to the pool after the client disconnected")
                                     .isZero());
        }
        finally
        {
            client.close();
        }
    }

    private Future<Response> fetch(String route, String rangeHeader)
    {
        HttpClient client = vertx.createHttpClient();
        RequestOptions options = new RequestOptions().setMethod(HttpMethod.GET).setHost(SOURCE_IP)
                                                     .setPort(server.actualPort()).setURI(route);
        if (rangeHeader != null)
        {
            options.addHeader(HttpHeaderNames.RANGE.toString(), rangeHeader);
        }
        return client.request(options)
                     .compose(HttpClientRequest::send)
                     .compose(response -> response.body().map(body -> new Response(response.statusCode(), body)))
                     .onComplete(ignored -> client.close());
    }

    private static class Response
    {
        final int status;
        final Buffer body;

        Response(int status, Buffer body)
        {
            this.status = status;
            this.body = body;
        }
    }

    /**
     * Asserts that the MD5 of the received bytes equals the digest the sidecar computes for the source file through
     * its digest endpoint, which reads the file independently of the Direct I/O stream. Then completes the test once
     * every Direct I/O read buffer has been returned to the pool.
     */
    private void assertDigestMatchesSourceFile(String route, byte[] received, VertxTestContext context)
    {
        fetch(route + "?digestAlgorithm=md5", null)
        .onFailure(context::failNow)
        .onSuccess(response -> context.verify(() -> {
            assertThat(response.status).isEqualTo(HttpResponseStatus.OK.code());
            String sourceDigest = response.body.toJsonObject().getString("digest");
            assertThat(md5Of(received)).as("MD5 of received content vs. digest of the source file")
                                        .isEqualTo(sourceDigest);
            completeOnceBuffersReturnedToPool(context);
        }));
    }

    private static String md5Of(byte[] bytes)
    {
        // A fresh algorithm per digest: the algorithm holds state, the provider does not.
        DigestAlgorithm md5 = MD5_PROVIDER.get();
        md5.update(bytes, 0, bytes.length);
        return md5.digest();
    }

    /**
     * Completes the test once every Direct I/O read buffer has been returned to the pool, or fails it if that does
     * not happen promptly. The server releases the buffer after the last write completes, which can be slightly
     * after the client has seen the end of the response. The 64 KiB chunk size configured below is larger than
     * Netty's thread-cache limit, so returned buffers show up in the pool's metrics immediately.
     */
    private void completeOnceBuffersReturnedToPool(VertxTestContext context)
    {
        DirectIoBufferPool bufferPool = injector.getInstance(DirectIoBufferPool.class);
        AtomicInteger attempts = new AtomicInteger();
        vertx.setPeriodic(10, timerId -> {
            long active = bufferPool.activeAllocations();
            if (active == 0)
            {
                vertx.cancelTimer(timerId);
                context.completeNow();
            }
            else if (attempts.incrementAndGet() >= 500)
            {
                vertx.cancelTimer(timerId);
                context.failNow(new AssertionError(active + " Direct I/O buffer(s) were never returned to the pool"));
            }
        });
    }

    private byte[] writeDataFile(String relativePath, int sizeInBytes) throws IOException
    {
        int slash = relativePath.lastIndexOf('/');
        Path dir = Path.of(sourceDataDirs.get(0), relativePath.substring(0, slash));
        Files.createDirectories(dir);
        Path file = prepareTestFile(dir, relativePath.substring(slash + 1), sizeInBytes);
        return Files.readAllBytes(file);
    }

    private static class DirectIoTestModule extends AbstractModule
    {
        private final List<InstanceMetadata> instanceMetaList;
        private final String source;
        private final String destination;

        DirectIoTestModule(List<InstanceMetadata> instanceMetaList, String source, String destination)
        {
            this.instanceMetaList = instanceMetaList;
            this.source = source;
            this.destination = destination;
        }

        @Override
        protected void configure()
        {
            LiveMigrationConfiguration liveMigrationConfig = spy(new LiveMigrationConfigurationImpl(
            Set.of(), Set.of(), Map.of(source, destination), 10, true, CHUNK_SIZE));

            SidecarConfiguration sidecarConfiguration =
            SidecarConfigurationImpl.builder()
                                    .liveMigrationConfiguration(liveMigrationConfig)
                                    .build();

            bind(SidecarConfiguration.class).toInstance(sidecarConfiguration);
            // A spy, so that tests can tell whether the Direct I/O reader (and with it the pool) was used
            InstancesMetadata instancesMetadata = mock(InstancesMetadata.class);
            when(instancesMetadata.instances()).thenReturn(instanceMetaList);
            bind(DirectIoBufferPool.class).toInstance(spy(new DirectIoBufferPool(instancesMetadata)));
            install(new HelperTestModules.InstanceMetadataTestModule(instanceMetaList));

            LiveMigrationStatusTracker statusTracker = mock(LiveMigrationStatusTracker.class);
            when(statusTracker.hasMigrationCompleted(any(InstanceMetadata.class)))
            .thenReturn(Future.succeededFuture(false));
            bind(LiveMigrationStatusTracker.class).toInstance(statusTracker);
        }
    }
}
