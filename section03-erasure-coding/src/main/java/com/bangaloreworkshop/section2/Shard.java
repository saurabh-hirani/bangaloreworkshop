package com.bangaloreworkshop.section2;

/**
 * Represents a single shard (data or parity).
 */
public record Shard(byte[] bytes) {
    public void write(byte[] fromData, int offset, int bytesRead) {
        System.arraycopy(fromData, offset, bytes, 0, Math.min(bytes.length, bytesRead));
    }
}


