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

package org.apache.cassandra.sidecar.utils;

import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import com.sun.nio.file.ExtendedOpenOption;
import io.netty.buffer.ByteBuf;

/**
 * Reads a file sequentially in fixed-size chunks using {@link ExtendedOpenOption#DIRECT Direct I/O}, bypassing the
 * operating system page cache. This keeps large, streamed-once files (such as SSTables during a live migration) from
 * evicting the hot pages that Cassandra relies on.
 *
 * <p>Direct I/O imposes alignment constraints: the destination buffer address, the file offset, and the read length
 * must all be multiples of the underlying storage block size. This class satisfies those constraints by taking a
 * single block-aligned direct buffer, whose capacity is a multiple of the block size, from a shared
 * {@link DirectIoBufferPool}, and by always issuing block-aligned reads. The final read of a file simply returns
 * fewer bytes at EOF, which is permitted even under Direct I/O.
 *
 * <p><b>Buffer ownership contract.</b> {@link #readChunk()} returns a <em>single, reused</em> buffer that is owned by
 * this instance. Callers must fully consume (write out) the returned buffer before calling {@link #readChunk()} again,
 * and must not release it. Any component the buffer is handed to must not release it either: Vert.x's
 * {@code HttpServerResponse.write} is safe, since it wraps the buffer in an unreleasable view before passing it to
 * Netty. The buffer is returned to the pool by {@link #close()}, and only then; an unbalanced
 * {@link ByteBuf#retain() retain} keeps it out of the pool for good.
 *
 * <p>This class is <b>not</b> thread-safe. Reads are expected to be serialized (typically by only reading the next
 * chunk once the previous one has been flushed downstream).
 */
public class DirectIoChunkReader implements AutoCloseable
{
    private final FileChannel channel;
    private final int blockSize;
    private final ByteBuf buffer;
    private final long endOffset;
    /** Block-aligned length requested on every read; the last read may return fewer bytes at EOF. */
    private final int readLength;
    private long offset;

    /**
     * Opens {@code path} for Direct I/O reading in chunks of approximately {@code chunkSize} bytes.
     *
     * @param path       the file to read
     * @param chunkSize  preferred chunk size in bytes (rounded up to a multiple of the block size)
     * @param bufferPool supplies the aligned read buffer
     * @return a reader over the file
     * @throws IOException                   if the file cannot be opened, e.g. Direct I/O is not supported
     * @throws UnsupportedOperationException if the platform does not support Direct I/O
     * @throws IllegalArgumentException      if {@code chunkSize} is not positive
     */
    public static DirectIoChunkReader open(Path path, int chunkSize, DirectIoBufferPool bufferPool) throws IOException
    {
        FileChannel channel = FileChannel.open(path, StandardOpenOption.READ, ExtendedOpenOption.DIRECT);
        try
        {
            return new DirectIoChunkReader(channel, blockSize(path), chunkSize, bufferPool);
        }
        catch (Throwable t)
        {
            // Do not leak the descriptor when anything after open() fails, e.g. the buffer pool cannot allocate
            try
            {
                channel.close();
            }
            catch (IOException e)
            {
                t.addSuppressed(e);
            }
            throw t;
        }
    }

    /**
     * Package-private constructor that works on any channel, so tests can run without Direct I/O.
     *
     * @param channel    readable channel; reads use absolute positions
     * @param blockSize  alignment block size in bytes
     * @param chunkSize  preferred chunk size in bytes (rounded up to a multiple of {@code blockSize})
     * @param bufferPool supplies the aligned read buffer
     */
    DirectIoChunkReader(FileChannel channel, int blockSize, int chunkSize, DirectIoBufferPool bufferPool)
    throws IOException
    {
        if (chunkSize <= 0)
        {
            throw new IllegalArgumentException("chunkSize must be positive, but was " + chunkSize);
        }
        if (blockSize <= 0)
        {
            throw new IllegalArgumentException("blockSize must be positive, but was " + blockSize);
        }
        if (null == bufferPool)
        {
            throw new IllegalArgumentException("bufferPool cannot be null");
        }

        this.channel = channel;
        this.blockSize = blockSize;
        this.offset = 0;
        this.endOffset = channel.size();

        // The pool rounds the chunk up to whole blocks, so the buffer's capacity is the block-aligned read length.
        this.buffer = bufferPool.allocate(chunkSize, blockSize);
        this.readLength = buffer.capacity();
    }

    /**
     * Reads the next chunk of the file into the reused buffer.
     * Never returns more than the length recorded at open, even if the file has grown since.
     *
     * @return the chunk, or {@code null} when the end of the file is reached
     * @throws EOFException if the file became shorter than expected
     * @throws IOException  if the read fails
     */
    public ByteBuf readChunk() throws IOException
    {
        if (offset >= endOffset)
        {
            return null;
        }

        buffer.clear();
        int readBytes = buffer.writeBytes(channel, offset, readLength);
        if (readBytes <= 0)
        {
            throw new EOFException("File ended after " + offset + " bytes, but " + endOffset + " bytes were expected");
        }
        if (readBytes < readLength && offset + readBytes < endOffset && readBytes % blockSize != 0)
        {
            // A short read that is a whole number of blocks leaves the next position aligned, so reading can go on.
            // Otherwise, Direct I/O cannot continue from the unaligned position: fail now, with a clear message,
            // instead of on the next read.
            throw new IOException("Short read of " + readBytes + " bytes instead of " + readLength
                                  + " at position " + offset + " of a file of " + endOffset + " bytes");
        }

        // Direct I/O always reads full blocks, so the last read can grab extra bytes if the file grew.
        // We only send the bytes that existed at open time, so cut the rest off.
        long remaining = endOffset - offset;
        if (readBytes > remaining)
        {
            readBytes = (int) remaining;
            buffer.writerIndex(readBytes);
        }
        offset += readBytes;
        return buffer;
    }

    /**
     * @return {@code true} if there are more bytes to read
     */
    public boolean hasRemaining()
    {
        return offset < endOffset;
    }

    /**
     * @return the total number of bytes to be read
     */
    public long length()
    {
        return endOffset;
    }

    /**
     * @return the number of bytes read so far
     */
    public long progress()
    {
        return offset;
    }

    /**
     * Closes the underlying channel and releases the internal buffer back to the pool.
     */
    @Override
    public void close() throws IOException
    {
        try
        {
            channel.close();
        }
        finally
        {
            buffer.release();
        }
    }

    private static int blockSize(Path path) throws IOException
    {
        long blockSize = Files.getFileStore(path).getBlockSize();
        // Direct I/O needs the block size to align reads. Without it, fail so the caller falls back to standard streaming.
        if (blockSize <= 0)
        {
            throw new IOException("Unknown block size for " + path + "; Direct I/O is not available");
        }
        return (int) blockSize;
    }
}
