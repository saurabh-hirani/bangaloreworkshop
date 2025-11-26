package com.bangaloreworkshop.section2;

import java.nio.file.Path;

/**
 * Represents the physical file for a shard index.
 */
public record ShardFile(int shardIndex, Path path) {
}


