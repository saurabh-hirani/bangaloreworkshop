package com.workshop.common;

import java.math.BigInteger;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Utility methods for hashing and partitioning.
 */
public class Utils {

    /**
     * Computes MD5 hash of the given bytes and returns as a positive BigInteger.
     * Used for partition selection based on message keys.
     * 
     * @param bytes The bytes to hash
     * @return The hash as a positive BigInteger
     */
    public static BigInteger hash(byte[] bytes) {
        byte[] result = hash("MD5", bytes);
        BigInteger hash = new BigInteger(result);
        return hash.abs();
    }

    /**
     * Computes hash using the specified algorithm.
     * 
     * @param type The hash algorithm (e.g., "MD5")
     * @param data The data to hash
     * @return The hash bytes
     */
    public static byte[] hash(String type, byte[] data) {
        try {
            MessageDigest messageDigest = MessageDigest.getInstance(type);
            return messageDigest.digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("Hash algorithm not found: " + type, e);
        }
    }
}

