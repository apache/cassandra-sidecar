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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.sidecar.cluster.InstancesMetadata;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;
import org.jetbrains.annotations.VisibleForTesting;

/**
 * A shared pool of block-aligned direct buffers for {@link DirectIoChunkReader Direct I/O} reads.
 *
 * <p>Direct I/O requires the destination buffer address to be aligned to the storage block size. Instead of
 * allocating a new direct buffer for every download, this pool hands out buffers from a dedicated
 * {@link PooledByteBufAllocator}, aligned to the block size of the first data directory. Releasing a buffer returns
 * its memory to the pool for reuse.
 *
 * <p>The allocator is created on the first pooled {@link #allocate(int, int)} call, because instance metadata may not
 * be loaded when the pool is injected. If the data directory block size is unknown, {@code allocate} throws and
 * creation is retried on the next call, so callers can fall back to a non-Direct I/O path.
 *
 * <p>When the platform does not support aligned pooled buffers, {@code allocate} returns an unpooled aligned buffer
 * instead. Its memory is reclaimed by the garbage collector, not by {@link ByteBuf#release() release}.
 */
@Singleton
public class DirectIoBufferPool
{
    private final InstancesMetadata instancesMetadata;
    private volatile PooledByteBufAllocator allocator;

    @Inject
    public DirectIoBufferPool(InstancesMetadata instancesMetadata)
    {
        this.instancesMetadata = instancesMetadata;
    }

    @VisibleForTesting
    DirectIoBufferPool(PooledByteBufAllocator allocator)
    {
        this.instancesMetadata = null;
        this.allocator = allocator;
    }

    /**
     * Allocates a direct buffer whose memory address is aligned to {@code blockSize}. The writable capacity is
     * {@code capacity} rounded up to a multiple of {@code blockSize}. The caller owns the returned buffer and must
     * {@link ByteBuf#release() release} it.
     *
     * @param capacity  the minimum capacity in bytes
     * @param blockSize the required address alignment in bytes
     * @return a block-aligned direct buffer
     * @throws IllegalArgumentException if {@code capacity} or {@code blockSize} is not positive, or the rounded
     *                                  capacity is too large
     * @throws IllegalStateException    if the pooled buffer is not aligned to {@code blockSize}, or the data
     *                                  directory block size is unknown
     * @throws UncheckedIOException     if the data directory block size cannot be read
     */
    public ByteBuf allocate(int capacity, int blockSize)
    {
        if (capacity <= 0)
        {
            throw new IllegalArgumentException("capacity must be positive, but was " + capacity);
        }
        if (blockSize <= 0)
        {
            throw new IllegalArgumentException("blockSize must be positive, but was " + blockSize);
        }
        int alignedCapacity = roundUp(capacity, blockSize);

        if (!PooledByteBufAllocator.isDirectMemoryCacheAlignmentSupported())
        {
            return allocateUnpooled(alignedCapacity, blockSize);
        }

        ByteBuf buffer = allocator().directBuffer(alignedCapacity, alignedCapacity);
        // Only hand out the buffer if it really is aligned, otherwise Direct I/O reads fail.
        if (!buffer.hasMemoryAddress() || buffer.memoryAddress() % blockSize != 0)
        {
            buffer.release();
            throw new IllegalStateException("Pooled buffer is not aligned to block size " + blockSize);
        }
        return buffer;
    }

    private static ByteBuf allocateUnpooled(int capacity, int blockSize)
    {
        // allocateDirect() does not guarantee an aligned base address, so over-allocate by one block and take a
        // block-aligned slice. wrappedBuffer() treats the wrapped memory as readable content, so clear it.
        return Unpooled.wrappedBuffer(ByteBuffer.allocateDirect(capacity + blockSize).alignedSlice(blockSize)).clear();
    }

    /**
     * Returns the number of pooled buffers currently handed out and not yet released. Buffers that bypass the pool's
     * thread-local caches (larger than {@code io.netty.allocator.maxCachedBufferCapacity}, 32 KiB by default) are
     * counted as released as soon as they are returned; smaller ones only once they are evicted from those caches.
     *
     * @return the number of active pooled allocations, or {@code 0} when aligned pooling is not supported
     */
    @VisibleForTesting
    public long activeAllocations()
    {
        if (!PooledByteBufAllocator.isDirectMemoryCacheAlignmentSupported())
        {
            return 0;
        }
        return allocator().metric().directArenas().stream().mapToLong(PoolArenaMetric::numActiveAllocations).sum();
    }

    /**
     * @return the pooled allocator backing this pool, created on first use
     */
    @VisibleForTesting
    PooledByteBufAllocator allocator()
    {
        PooledByteBufAllocator result = allocator;
        if (result == null)
        {
            synchronized (this)
            {
                result = allocator;
                if (result == null)
                {
                    result = createAllocator(dataDirectoryBlockSize());
                    allocator = result;
                }
            }
        }
        return result;
    }

    /**
     * @return the block size of the first data directory of the first instance
     * @throws IllegalStateException if there is no instance or data directory, or the block size is unknown
     * @throws UncheckedIOException  if the file store of the data directory cannot be read
     */
    private int dataDirectoryBlockSize()
    {
        List<InstanceMetadata> instances = instancesMetadata.instances();
        if (instances.isEmpty())
        {
            throw new IllegalStateException("No instances available to determine the data directory block size");
        }
        List<String> dataDirs = instances.get(0).dataDirs();
        if (dataDirs.isEmpty())
        {
            throw new IllegalStateException("No data directories available to determine the block size");
        }
        String dataDir = dataDirs.get(0);
        long blockSize;
        try
        {
            blockSize = Files.getFileStore(Path.of(dataDir)).getBlockSize();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException("Unable to read the block size of data directory " + dataDir, e);
        }
        if (blockSize <= 0 || blockSize > Integer.MAX_VALUE)
        {
            throw new IllegalStateException("Unknown block size " + blockSize + " for data directory " + dataDir);
        }
        return (int) blockSize;
    }

    /**
     * @param alignment the address alignment of pooled buffers in bytes; must be a power of two
     * @return a pooled allocator for direct buffers aligned to {@code alignment}
     * @throws IllegalArgumentException      if the alignment or the Netty page size configuration is invalid
     * @throws UnsupportedOperationException if the platform does not support aligned pooled buffers
     */
    @VisibleForTesting
    static PooledByteBufAllocator createAllocator(int alignment)
    {
        return new PooledByteBufAllocator(true,
                                          0, // direct buffers only, no heap arenas
                                          // at least one direct arena, otherwise Netty silently returns
                                          // unpooled (unaligned) buffers
                                          Math.max(1, PooledByteBufAllocator.defaultNumDirectArena()),
                                          PooledByteBufAllocator.defaultPageSize(),
                                          PooledByteBufAllocator.defaultMaxOrder(),
                                          PooledByteBufAllocator.defaultSmallCacheSize(),
                                          PooledByteBufAllocator.defaultNormalCacheSize(),
                                          PooledByteBufAllocator.defaultUseCacheForAllThreads(),
                                          alignment);
    }

    /**
     * Rounds {@code length} up to the next multiple of {@code blockSize}. The result is kept small enough that the
     * unpooled path can add one block of alignment slack without overflowing.
     */
    private static int roundUp(int length, int blockSize)
    {
        long rounded = ((long) length + blockSize - 1) / blockSize * blockSize;
        if (rounded > Integer.MAX_VALUE - blockSize)
        {
            throw new IllegalArgumentException("capacity " + length + " is too large for block size " + blockSize);
        }
        return (int) rounded;
    }
}
