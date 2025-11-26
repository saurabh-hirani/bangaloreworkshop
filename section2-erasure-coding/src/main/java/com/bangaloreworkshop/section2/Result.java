package com.bangaloreworkshop.section2;

import java.nio.file.Path;
import java.util.List;

/**
 * Immutable result returned by {@link ErasureEncode#encode(java.io.InputStream)}.
 */
public record Result(Path directory,
                     List<ShardFile> shardFiles,
                     int totalSize,
                     int noOfDataShards,
                     int noOfParityShards) {
}


