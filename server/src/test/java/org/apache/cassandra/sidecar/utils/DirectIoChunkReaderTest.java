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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.vertx.core.buffer.impl.BufferImpl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link DirectIoChunkReader}.
 *
 * <p>The chunking/EOF logic is exercised through the package-private constructor over a plain (non-Direct-I/O)
 * channel so the tests are deterministic regardless of whether the test filesystem supports Direct I/O. A separate
 * test attempts a real Direct I/O read and is skipped (not failed) on filesystems that do not support it.
 */
class DirectIoChunkReaderTest
{
    private DirectIoBufferPool bufferPool;

    @BeforeEach
    void createBufferPool()
    {
        assumeThat(PooledByteBufAllocator.isDirectMemoryCacheAlignmentSupported())
        .as("Aligned pooled direct buffers are supported on this platform")
        .isTrue();
        bufferPool = new DirectIoBufferPool(DirectIoBufferPool.createAllocator(4096));
    }

    @TempDir
    Path tempDir;

    @Test
    void testReadsSingleChunkFileAndReportsEof() throws IOException
    {
        byte[] content = bytes(300);
        Path file = write("small.db", content);

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
             DirectIoChunkReader reader = new DirectIoChunkReader(channel, 512, 4096, bufferPool))
        {
            assertThat(reader.length()).isEqualTo(content.length);
            assertThat(reader.progress()).isZero();
            assertThat(reader.hasRemaining()).isTrue();

            ByteBuf chunk = reader.readChunk();
            assertThat(chunk).isNotNull();
            assertThat(chunk.readableBytes()).isEqualTo(content.length);
            assertThat(readAll(chunk)).isEqualTo(content);

            assertThat(reader.progress()).isEqualTo(content.length);
            assertThat(reader.hasRemaining()).isFalse();
            assertThat(reader.readChunk()).isNull();
        }
    }

    @Test
    void testReconstructsMultiChunkFileAndReusesTheSameBuffer() throws IOException
    {
        int blockSize = 512;
        int chunkSize = 512;
        byte[] content = bytes(2000); // 3 full chunks + a 464-byte tail
        Path file = write("multi.db", content);

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
             DirectIoChunkReader reader = new DirectIoChunkReader(channel, blockSize, chunkSize, bufferPool))
        {
            byte[] reassembled = new byte[content.length];
            int offset = 0;
            ByteBuf firstBuffer = null;
            int chunkCount = 0;

            ByteBuf chunk;
            while ((chunk = reader.readChunk()) != null)
            {
                chunkCount++;
                if (firstBuffer == null)
                {
                    firstBuffer = chunk;
                }
                else
                {
                    // The reader must hand back the same reused buffer instance on every call (bounded memory).
                    assertThat(chunk).isSameAs(firstBuffer);
                }
                int readable = chunk.readableBytes();
                assertThat(readable).isLessThanOrEqualTo(chunkSize);
                chunk.readBytes(reassembled, offset, readable);
                offset += readable;
            }

            assertThat(offset).isEqualTo(content.length);
            assertThat(reassembled).isEqualTo(content);
            assertThat(chunkCount).isEqualTo(4);
            assertThat(reader.progress()).isEqualTo(content.length);
        }
    }

    @Test
    void testRoundsChunkSizeUpToBlockSize() throws IOException
    {
        int blockSize = 512;
        // A chunk size that is not a multiple of the block size must still read the whole file correctly.
        int unalignedChunkSize = 700;
        byte[] content = bytes(4096);
        Path file = write("aligned.db", content);

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
             DirectIoChunkReader reader = new DirectIoChunkReader(channel, blockSize, unalignedChunkSize, bufferPool))
        {
            byte[] reassembled = new byte[content.length];
            int offset = 0;
            ByteBuf chunk;
            while ((chunk = reader.readChunk()) != null)
            {
                // Every read length is rounded up to a whole number of blocks (1024 here), except the tail at EOF.
                assertThat(chunk.readableBytes() % blockSize == 0 || !reader.hasRemaining()).isTrue();
                int readable = chunk.readableBytes();
                chunk.readBytes(reassembled, offset, readable);
                offset += readable;
            }
            assertThat(reassembled).isEqualTo(content);
        }
    }

    @Test
    void testRejectsNonPositiveChunkSize() throws IOException
    {
        Path file = write("x.db", bytes(10));
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ))
        {
            assertThatThrownBy(() -> new DirectIoChunkReader(channel, 512, 0, bufferPool))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("chunkSize");
            assertThatThrownBy(() -> new DirectIoChunkReader(channel, 512, -1, bufferPool))
            .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void testCloseReleasesBufferAndClosesChannel() throws IOException
    {
        Path file = write("close.db", bytes(100));
        FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
        DirectIoChunkReader reader = new DirectIoChunkReader(channel, 512, 4096, bufferPool);

        ByteBuf chunk = reader.readChunk();
        assertThat(chunk.refCnt()).isEqualTo(1);

        reader.close();

        assertThat(chunk.refCnt()).isZero();
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testReadsIntoPooledBufferAndReturnsItToThePoolOnClose() throws IOException
    {
        byte[] content = bytes(10_000);
        Path file = write("pooled.db", content);

        FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
        DirectIoChunkReader reader = new DirectIoChunkReader(channel, 4096, 4096, bufferPool);
        byte[] reassembled = new byte[content.length];
        int offset = 0;
        ByteBuf chunk = null;
        ByteBuf next;
        while ((next = reader.readChunk()) != null)
        {
            chunk = next;
            assertThat(chunk.alloc()).isSameAs(bufferPool.allocator());
            assertThat(chunk.memoryAddress() % 4096).isZero();
            int readable = chunk.readableBytes();
            chunk.readBytes(reassembled, offset, readable);
            offset += readable;
        }
        assertThat(reassembled).isEqualTo(content);

        reader.close();
        assertThat(chunk.refCnt()).isZero();
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void testNeverReadsPastTheLengthRecordedAtOpenWhenTheFileGrows() throws IOException
    {
        byte[] original = bytes(1000);
        Path file = write("growing.db", original);

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
             DirectIoChunkReader reader = new DirectIoChunkReader(channel, 512, 4096, bufferPool))
        {
            // The file grows after it was opened, as an SSTable still being written by compaction would
            Files.write(file, bytes(3000), StandardOpenOption.APPEND);

            ByteBuf chunk = reader.readChunk();
            assertThat(chunk.readableBytes()).isEqualTo(original.length);
            assertThat(readAll(chunk)).isEqualTo(original);
            assertThat(reader.progress()).isEqualTo(original.length);
            assertThat(reader.hasRemaining()).isFalse();
            assertThat(reader.readChunk()).isNull();
        }
    }

    @Test
    void testFailsWhenTheFileIsTruncatedBeforeTheRecordedLength() throws IOException
    {
        Path file = write("truncated.db", bytes(3000));

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
             DirectIoChunkReader reader = new DirectIoChunkReader(channel, 512, 1024, bufferPool))
        {
            assertThat(reader.readChunk().readableBytes()).isEqualTo(1024);

            try (FileChannel writer = FileChannel.open(file, StandardOpenOption.WRITE))
            {
                writer.truncate(1024);
            }

            // Returning null here would let the caller end a response shorter than the length it advertised
            assertThatThrownBy(reader::readChunk)
            .isInstanceOf(EOFException.class)
            .hasMessageContaining("1024")
            .hasMessageContaining("3000");
        }
    }

    @Test
    void testFailsWithAClearErrorOnAnUnalignedShortReadInTheMiddleOfTheFile() throws IOException
    {
        // Direct I/O needs every read position to be block-aligned, so a short read cannot be continued
        FileChannel channel = mock(FileChannel.class);
        when(channel.size()).thenReturn(3L * 4096);
        when(channel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
            invocation.<ByteBuffer>getArgument(0).put(new byte[700]);
            return 700;
        });

        try (DirectIoChunkReader reader = new DirectIoChunkReader(channel, 4096, 4096, bufferPool))
        {
            assertThatThrownBy(reader::readChunk)
            .isInstanceOf(IOException.class)
            .hasMessageContaining("Short read of 700 bytes instead of 4096");
        }
    }

    @Test
    void testContinuesAfterAShortReadThatIsAWholeNumberOfBlocks() throws IOException
    {
        // The next read position is still block-aligned, so there is no reason to fail
        FileChannel channel = mock(FileChannel.class);
        when(channel.size()).thenReturn(3L * 4096);
        when(channel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
            invocation.<ByteBuffer>getArgument(0).put(new byte[4096]);
            return 4096;
        });

        try (DirectIoChunkReader reader = new DirectIoChunkReader(channel, 4096, 2 * 4096, bufferPool))
        {
            ByteBuf chunk = reader.readChunk();
            assertThat(chunk.readableBytes()).isEqualTo(4096);
            assertThat(reader.progress()).isEqualTo(4096);
            assertThat(reader.hasRemaining()).isTrue();
        }
    }

    @Test
    void testVertxWriteDoesNotReleaseTheReusedBuffer() throws IOException
    {
        // Vert.x passes Netty an unreleasable view of the buffer, so Netty's release after writing is a no-op. The
        // reader must therefore stay the only owner: retaining the buffer before each write would leak it.
        Path file = write("vertx.db", bytes(100));
        FileChannel channel = FileChannel.open(file, StandardOpenOption.READ);
        DirectIoChunkReader reader = new DirectIoChunkReader(channel, 512, 4096, bufferPool);

        ByteBuf chunk = reader.readChunk();
        assertThat(chunk.refCnt()).isEqualTo(1);

        // Wrapping the chunk and getting the view Vert.x passes to Netty must not take an extra reference
        ByteBuf passedToNetty = BufferImpl.buffer(chunk).getByteBuf();
        assertThat(chunk.refCnt()).isEqualTo(1);
        assertThat(passedToNetty.refCnt()).isEqualTo(1);

        // Netty's release after writing is a no-op on the view, and the reader's buffer is untouched
        assertThat(passedToNetty.release()).isFalse();
        assertThat(chunk.refCnt()).isEqualTo(1);

        reader.close();
        assertThat(chunk.refCnt()).isZero();
    }

    @Test
    void testReadsFileUsingRealDirectIoWhenSupported() throws IOException
    {
        byte[] content = bytes(200_000); // spans several 64 KiB chunks
        Path file = write("direct.db", content);

        DirectIoChunkReader reader;
        try
        {
            reader = DirectIoChunkReader.open(file, 64 * 1024, bufferPool);
        }
        catch (IOException | UnsupportedOperationException e)
        {
            // O_DIRECT is not supported on every filesystem (e.g. tmpfs); skip rather than fail.
            assumeThat(e).as("Direct I/O is supported on this filesystem").isNull();
            return;
        }

        try (DirectIoChunkReader r = reader)
        {
            byte[] reassembled = new byte[content.length];
            int offset = 0;
            ByteBuf chunk;
            while ((chunk = r.readChunk()) != null)
            {
                int readable = chunk.readableBytes();
                chunk.readBytes(reassembled, offset, readable);
                offset += readable;
            }
            assertThat(offset).isEqualTo(content.length);
            assertThat(reassembled).isEqualTo(content);
        }
    }

    private Path write(String name, byte[] content) throws IOException
    {
        Path file = tempDir.resolve(name);
        Files.write(file, content);
        return file;
    }

    private static byte[] bytes(int size)
    {
        byte[] content = new byte[size];
        ThreadLocalRandom.current().nextBytes(content);
        return content;
    }

    private static byte[] readAll(ByteBuf buf)
    {
        byte[] out = new byte[buf.readableBytes()];
        buf.readBytes(out);
        return out;
    }
}
