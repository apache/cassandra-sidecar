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

import java.nio.file.Path;
import java.nio.file.Paths;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.buffer.impl.BufferImpl;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.RoutingContext;
import org.apache.cassandra.sidecar.concurrent.ExecutorPools;
import org.apache.cassandra.sidecar.config.LiveMigrationConfiguration;
import org.apache.cassandra.sidecar.config.SidecarConfiguration;
import org.apache.cassandra.sidecar.handlers.FileStreamHandler;
import org.apache.cassandra.sidecar.utils.DirectIoBufferPool;
import org.apache.cassandra.sidecar.utils.DirectIoChunkReader;

/**
 * Streams a live-migration file to the client using {@link DirectIoChunkReader Direct I/O}, bypassing the OS page
 * cache so that data streamed once does not evict Cassandra's hot pages.
 *
 * <p>This handler is a conditional link in the live-migration file route. It only serves the request itself when
 * <ul>
 *     <li>Direct I/O streaming is {@linkplain LiveMigrationConfiguration#directIoStreamingEnabled() enabled}, and</li>
 *     <li>the request has no {@code Range} header (range requests keep using the standard streaming path), and</li>
 *     <li>the file can be opened for Direct I/O on this platform/filesystem.</li>
 * </ul>
 * In every other case, or if Direct I/O is unsupported at runtime, it delegates to the next handler in the chain
 * (the standard {@link FileStreamHandler}), preserving range support, rate limiting and metrics on that path.
 *
 * <p>Backpressure is honored by only reading the next chunk once the previous chunk has been fully flushed to the
 * client. Combined with the single reused buffer inside {@link DirectIoChunkReader}, this bounds the memory held per
 * in-flight download to a single chunk, so a slow client stalls the read loop rather than causing unbounded buffering.
 * That buffer comes from the shared {@link DirectIoBufferPool} and is returned to it when the download finishes.
 * The last chunk is sent together with the end of the response, so the response (and the live-migration concurrency
 * permit tied to it) completes as soon as the final bytes are written.
 *
 * <p>The first chunk is read before any response header is sent. If that read fails, for example on a filesystem
 * that accepts Direct I/O on open but rejects the read, the request falls back to the standard streaming path.
 */
@Singleton
public class LiveMigrationDirectFileStreamHandler implements Handler<RoutingContext>
{
    private static final Logger LOGGER = LoggerFactory.getLogger(LiveMigrationDirectFileStreamHandler.class);

    private final SidecarConfiguration sidecarConfiguration;
    private final DirectIoBufferPool bufferPool;
    private final ExecutorPools executorPools;

    @Inject
    public LiveMigrationDirectFileStreamHandler(SidecarConfiguration sidecarConfiguration,
                                                DirectIoBufferPool bufferPool,
                                                ExecutorPools executorPools)
    {
        this.sidecarConfiguration = sidecarConfiguration;
        this.bufferPool = bufferPool;
        this.executorPools = executorPools;
    }

    private static void closeQuietly(DirectIoChunkReader reader)
    {
        try
        {
            reader.close();
        }
        catch (Exception e)
        {
            LOGGER.info("Failed to close Direct I/O reader", e);
        }
    }

    @Override
    public void handle(RoutingContext context)
    {
        LiveMigrationConfiguration lmConfig = sidecarConfiguration.liveMigrationConfiguration();
        if (!lmConfig.directIoStreamingEnabled()
            || context.request().headers().contains(HttpHeaderNames.RANGE))
        {
            // Direct I/O disabled, or a range was requested: let the standard streaming path handle it.
            context.next();
            return;
        }

        String file = context.get(FileStreamHandler.FILE_PATH_CONTEXT_KEY);
        Path path = Paths.get(file);
        int chunkSize = lmConfig.directIoChunkSizeBytes();

        // Opening the channel and querying the file store are blocking calls; run them off the event loop.
        executorPools.service()
                     .executeBlocking(() -> DirectIoChunkReader.open(path, chunkSize, bufferPool), false)
                     .onFailure(cause -> {
                         // Direct I/O is not available for this file (e.g. unsupported filesystem) or the file could
                         // not be opened. Fall back to the standard streaming path, which reports errors consistently.
                         LOGGER.warn("Direct I/O streaming unavailable for '{}', falling back to standard streaming",
                                      file, cause);
                         fallBack(context);
                     })
                     .onSuccess(reader -> stream(context, file, reader));
    }

    private void stream(RoutingContext context, String file, DirectIoChunkReader reader)
    {
        long fileLength = reader.length();
        if (fileLength <= 0)
        {
            // Nothing to stream; let the standard path apply its empty-file semantics.
            closeQuietly(reader);
            fallBack(context);
            return;
        }

        // Read the first chunk before committing any response header. If that fails (e.g. a filesystem that accepts
        // Direct I/O on open but rejects the read), nothing has been sent yet and standard streaming can take over.
        executorPools.service()
                     .executeBlocking(reader::readChunk, false)
                     .onFailure(cause -> {
                         LOGGER.debug("Direct I/O read unavailable for '{}', falling back to standard streaming",
                                      file, cause);
                         closeQuietly(reader);
                         fallBack(context);
                     })
                     .onSuccess(firstChunk -> startStreaming(context, file, reader, fileLength, firstChunk));
    }

    /**
     * Hands the request to the standard streaming path, unless the response already ended (e.g. the request timed
     * out while Direct I/O was being attempted), in which case there is nothing left to do.
     */
    private static void fallBack(RoutingContext context)
    {
        if (context.response().ended() || context.response().closed())
        {
            return;
        }
        context.next();
    }

    private void startStreaming(RoutingContext context, String file, DirectIoChunkReader reader, long fileLength,
                                ByteBuf firstChunk)
    {
        HttpServerResponse response = context.response();
        if (response.ended() || response.closed())
        {
            // The request already finished while the file was being opened and read, e.g. the
            // request timeout fired or the client disconnected. Nothing can be written.
            LOGGER.debug("Response for '{}' ended before Direct I/O streaming started", file);
            closeQuietly(reader);
            return;
        }

        // Attach the close handler before touching the response, so the reader is released
        // however streaming ends, including a synchronous throw from the response.
        Promise<Void> promise = Promise.promise();
        // A single handler, because Vert.x does not guarantee the order of multiple handlers on
        // one future: log and reset first, then close the reader.
        promise.future().onComplete(ar -> {
            try
            {
                if (ar.succeeded())
                {
                    LOGGER.debug("Completed Direct I/O streaming of '{}' ({} bytes)", file, fileLength);
                }
                else
                {
                    LOGGER.warn("Direct I/O streaming failed for '{}' after {} bytes",
                                file, reader.progress(), ar.cause());
                    // Headers already carry Content-Length, so no error status is possible.
                    // reset() aborts the response so the client sees a failed transfer instead
                    // of waiting for missing bytes.
                    if (!response.ended())
                    {
                        response.reset();
                    }
                }
            }
            finally
            {
                closeQuietly(reader);
            }
        });
        response.putHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(fileLength));
        if (!response.headers().contains(HttpHeaderNames.CONTENT_TYPE))
        {
            response.putHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_OCTET_STREAM);
        }
        writeChunk(context, reader, firstChunk, promise);
    }

    private void writeChunk(RoutingContext context, DirectIoChunkReader reader, ByteBuf chunk, Promise<Void> promise)
    {
        // Wrap the reader's Netty direct buffer zero-copy. No retain is needed: Vert.x hands Netty an unreleasable
        // view of it, so the reader keeps sole ownership and releases it on close.
        try
        {
            Buffer buffer = BufferImpl.buffer(chunk);
            HttpServerResponse response = context.response();
            if (!reader.hasRemaining())
            {
                // Last chunk: end the response with it instead of reading again to discover EOF.
                response.end(buffer).onComplete(promise);
                return;
            }
            response.write(buffer)
                    .onSuccess(v -> writeNextChunk(context, reader, promise))
                    .onFailure(promise::tryFail);
        }
        catch (RuntimeException e)
        {
            promise.tryFail(e);
        }
    }

    private void writeNextChunk(RoutingContext context, DirectIoChunkReader reader, Promise<Void> promise)
    {
        // Reads run on a worker thread and writes on the event loop. The next read starts only after the previous
        // write finishes, so reads never overlap and slow clients slow down the reads.
        // Each read is issued only while bytes remain (the last chunk ends the response), so readChunk never returns null here.
        executorPools.service()
                     .executeBlocking(reader::readChunk, false)
                     .onFailure(promise::tryFail)
                     .onSuccess(chunk -> writeChunk(context, reader, chunk, promise));
    }
}
