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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import org.apache.cassandra.sidecar.cluster.InstancesMetadata;
import org.apache.cassandra.sidecar.cluster.instance.InstanceMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link DirectIoBufferPool}.
 */
class DirectIoBufferPoolTest
{
    private static final int TEST_ALIGNMENT = 8 * 1024;

    @TempDir
    Path tempDir;

    @BeforeEach
    void requireAlignedPooling()
    {
        assumeThat(PooledByteBufAllocator.isDirectMemoryCacheAlignmentSupported())
        .as("Aligned pooled direct buffers are supported on this platform")
        .isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = { 512, 4096, 8192, 16 * 1024, 64 * 1024 })
    void testAllocatesAlignedBuffersFromThePool(int blockSize)
    {
        // Like production, where the allocator is aligned to the data directory block size
        DirectIoBufferPool pool = new DirectIoBufferPool(DirectIoBufferPool.createAllocator(blockSize));

        for (int capacity : new int[]{ 4096, 64 * 1024, 1024 * 1024 })
        {
            ByteBuf buffer = pool.allocate(capacity, blockSize);
            try
            {
                // The pool rounds the capacity up to a multiple of the block size
                int expectedCapacity = (capacity + blockSize - 1) / blockSize * blockSize;
                assertThat(buffer.alloc()).isSameAs(pool.allocator());
                assertThat(buffer.isDirect()).isTrue();
                assertThat(buffer.capacity()).isEqualTo(expectedCapacity);
                assertThat(buffer.memoryAddress() % blockSize).isZero();
            }
            finally
            {
                buffer.release();
            }
        }
    }

    @Test
    void testRoundsCapacityUpToBlockSize()
    {
        DirectIoBufferPool pool = new DirectIoBufferPool(DirectIoBufferPool.createAllocator(TEST_ALIGNMENT));

        ByteBuf buffer = pool.allocate(1000, 512);
        try
        {
            assertThat(buffer.capacity()).isEqualTo(1024);
            assertThat(buffer.memoryAddress() % 512).isZero();
        }
        finally
        {
            buffer.release();
        }
    }

    @Test
    void testRejectsInvalidArguments()
    {
        DirectIoBufferPool pool = new DirectIoBufferPool(DirectIoBufferPool.createAllocator(TEST_ALIGNMENT));

        assertThatThrownBy(() -> pool.allocate(0, 512)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> pool.allocate(-1, 512)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> pool.allocate(4096, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> pool.allocate(4096, -512)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> pool.allocate(Integer.MAX_VALUE, 4096)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testAllocatorIsAlignedToDataDirectoryBlockSize() throws IOException
    {
        long blockSize = Files.getFileStore(tempDir).getBlockSize();
        assumeThat(blockSize).as("the temp directory reports a power-of-two block size")
                             .isPositive().matches(size -> Long.bitCount(size) == 1);

        DirectIoBufferPool pool = new DirectIoBufferPool(instancesMetadataWithDataDir());

        ByteBuf buffer = pool.allocate(4096, (int) blockSize);
        try
        {
            assertThat(buffer.alloc()).isSameAs(pool.allocator());
            assertThat(buffer.memoryAddress() % blockSize).isZero();
        }
        finally
        {
            buffer.release();
        }
    }

    @Test
    void testAllocateFailsUntilDataDirectoryBlockSizeIsAvailable() throws IOException
    {
        long blockSize = Files.getFileStore(tempDir).getBlockSize();
        assumeThat(blockSize).as("the temp directory reports a power-of-two block size")
                             .isPositive().matches(size -> Long.bitCount(size) == 1);

        // No instances yet (for example metadata is not loaded), so the block size cannot be determined
        InstancesMetadata instancesMetadata = mock(InstancesMetadata.class);
        when(instancesMetadata.instances()).thenReturn(List.of());
        DirectIoBufferPool pool = new DirectIoBufferPool(instancesMetadata);

        assertThatThrownBy(() -> pool.allocate(4096, 512)).isInstanceOf(IllegalStateException.class);

        // The failure is not cached: once an instance is available, the pool creates its allocator
        InstanceMetadata instance = mock(InstanceMetadata.class);
        when(instance.dataDirs()).thenReturn(List.of(tempDir.toString()));
        when(instancesMetadata.instances()).thenReturn(List.of(instance));

        ByteBuf buffer = pool.allocate(4096, (int) blockSize);
        try
        {
            assertThat(buffer.alloc()).isSameAs(pool.allocator());
        }
        finally
        {
            buffer.release();
        }
    }

    @Test
    void testAllocateFailsWhenInstanceHasNoDataDirectories()
    {
        InstanceMetadata instance = mock(InstanceMetadata.class);
        when(instance.dataDirs()).thenReturn(List.of());
        InstancesMetadata instancesMetadata = mock(InstancesMetadata.class);
        when(instancesMetadata.instances()).thenReturn(List.of(instance));
        DirectIoBufferPool pool = new DirectIoBufferPool(instancesMetadata);

        assertThatThrownBy(() -> pool.allocate(4096, 512)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testReleaseReturnsBufferToThePool()
    {
        // No thread caches, so a released buffer goes straight back to the arena and is visible in its metrics
        PooledByteBufAllocator allocator = new PooledByteBufAllocator(true, 0, 1, 8192, 9, 0, 0, false, TEST_ALIGNMENT);
        DirectIoBufferPool pool = new DirectIoBufferPool(allocator);

        ByteBuf first = pool.allocate(64 * 1024, 4096);
        assertThat(pool.activeAllocations()).isEqualTo(1);
        long firstAddress = first.memoryAddress();
        first.release();
        assertThat(pool.activeAllocations()).isZero();

        // The memory of the released buffer is reused rather than allocating new direct memory
        ByteBuf second = pool.allocate(64 * 1024, 4096);
        try
        {
            assertThat(second.memoryAddress()).isEqualTo(firstAddress);
        }
        finally
        {
            second.release();
        }
    }

    private InstancesMetadata instancesMetadataWithDataDir()
    {
        InstanceMetadata instance = mock(InstanceMetadata.class);
        when(instance.dataDirs()).thenReturn(List.of(tempDir.toString()));
        InstancesMetadata instancesMetadata = mock(InstancesMetadata.class);
        when(instancesMetadata.instances()).thenReturn(List.of(instance));
        return instancesMetadata;
    }
}
