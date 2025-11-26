package com.bangaloreworkshop.section2;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Writes shard data sequentially into the shard's backing file.
 */
final class ShardFileWriter implements Closeable {
    private final int shardIndex;
    private final Path path;
    private final OutputStream outputStream;

    ShardFileWriter(int shardIndex, Path path) throws IOException {
        this.shardIndex = shardIndex;
        this.path = path;
        this.outputStream = new BufferedOutputStream(Files.newOutputStream(path));
    }

    void append(byte[] data) throws IOException {
        outputStream.write(data);
    }

    ShardFile toShardFile() {
        return new ShardFile(shardIndex, path);
    }

    @Override
    public void close() throws IOException {
        outputStream.close();
    }
}


