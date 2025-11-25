package com.bangaloreworkshop.section2;

import com.backblaze.erasure.ReedSolomon;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;

public class ErasureEncode {

    private static final int BYTES_IN_INT = 4;
    private static final int BLOCK_SIZE = 1024 * 1024; // 1MB blocks, similar to MinIO

    /**
     * Encodes a file by reading it in blocks and writing shards to separate files.
     * Similar to MinIO's putObject method.
     * 
     * @param inputStream Input stream to read from
     * @param outputDir Directory where shard files will be written
     * @param fileName Base name for the shard files
     * @param dataShards Number of data shards
     * @param parityShards Number of parity shards
     * @return Total bytes read from input
     */
    public long encodeToFiles(InputStream inputStream, Path outputDir, String fileName, 
                              int dataShards, int parityShards) throws IOException {
        
        Files.createDirectories(outputDir);

        int totalShards = dataShards + parityShards;
        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        
        // Create output streams for each shard file
        OutputStream[] shardStreams = new OutputStream[totalShards];

        try {

            for (int i = 0; i < totalShards; i++) {
                Path shardFile = outputDir.resolve(fileName + "." + i);
                shardStreams[i] = new FileOutputStream(shardFile.toFile());
            }
            
            long totalBytesRead = 0;
            byte[] buffer = new byte[BLOCK_SIZE];
            int bytesRead;
            // Read input in blocks and encode each block
            while ((bytesRead = inputStream.read(buffer)) > 0) {
                totalBytesRead += bytesRead;
                
                // Calculate shard size for this block
                int shardSize = getBytesInShard(dataShards, bytesRead);
                int blockSize = shardSize * dataShards;

                // Create buffer with padding if needed
                byte[] paddedBuffer = new byte[blockSize];
                System.arraycopy(buffer, 0, paddedBuffer, 0, bytesRead);
                
                // Create shards for this block
                byte[][] shards = new byte[totalShards][shardSize];
                
                // Split data into data shards
                for (int i = 0; i < dataShards; i++) {
                    System.arraycopy(paddedBuffer, i * shardSize, shards[i], 0, shardSize);
                }
                
                // Calculate parity shards
                reedSolomon.encodeParity(shards, 0, shardSize);
                
                // Write each shard to its file
                for (int i = 0; i < totalShards; i++) {
                    shardStreams[i].write(shards[i]);
                }
            }
            
            // Write metadata file with original size
            Path metadataFile = outputDir.resolve(fileName + ".metadata");
            try (DataOutputStream metaOut = new DataOutputStream(
                    new FileOutputStream(metadataFile.toFile()))) {
                metaOut.writeLong(totalBytesRead);
                metaOut.writeInt(dataShards);
                metaOut.writeInt(parityShards);
            }
            
            return totalBytesRead;
            
        } finally {
            // Close all shard streams
            for (OutputStream stream : shardStreams) {
                if (stream != null) {
                    try {
                        stream.close();
                    } catch (IOException e) {
                        // Log but continue closing others
                    }
                }
            }
        }
    }

    static int getBytesInShard(int noOfShards, int bytesInBlock) {
        int bytesWithPadding = bytesInBlock + paddingBytes(bytesInBlock, noOfShards);
        //make the total bytes evenly divisible by number of shards.
        return bytesWithPadding / noOfShards;
    }

    static int paddingBytes(int bytesInBlock, int noOfShards) {
        int remainder = bytesInBlock % noOfShards;
        return remainder == 0 ? 0 : noOfShards - remainder;
    }

    /**
     * Decodes data from shard files and writes to output stream.
     * Similar to MinIO's getObject method.
     * 
     * @param inputDir Directory containing shard files
     * @param fileName Base name of the shard files
     * @param outputStream Stream to write decoded data to
     */
    public void decodeFromFiles(Path inputDir, String fileName, OutputStream outputStream) 
            throws IOException {
        
        // Read metadata
        Path metadataFile = inputDir.resolve(fileName + ".metadata");
        long originalSize;
        int dataShards;
        int parityShards;
        
        try (DataInputStream metaIn = new DataInputStream(
                new FileInputStream(metadataFile.toFile()))) {
            originalSize = metaIn.readLong();
            dataShards = metaIn.readInt();
            parityShards = metaIn.readInt();
        }
        
        int totalShards = dataShards + parityShards;
        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        
        // Open input streams for shard files
        InputStream[] shardStreams = new InputStream[totalShards];
        boolean[] shardPresent = new boolean[totalShards];
        
        try {
            for (int i = 0; i < totalShards; i++) {
                Path shardFile = inputDir.resolve(fileName + "." + i);
                if (Files.exists(shardFile)) {
                    shardStreams[i] = new FileInputStream(shardFile.toFile());
                    shardPresent[i] = true;
                }
            }
            
            long bytesWritten = 0;
            
            // Read and decode blocks
            while (bytesWritten < originalSize) {
                // Calculate how much data remains to read
                long remainingData = originalSize - bytesWritten;
                int blockToRead = (int) Math.min(BLOCK_SIZE, remainingData);
                
                // Calculate the shard size for this block (same logic as encoding)
                int currentShardSize = getBytesInShard(dataShards, blockToRead);
                
                // Allocate shard arrays for this block
                byte[][] shards = new byte[totalShards][currentShardSize];
                
                // Read current block from each shard file
                for (int i = 0; i < totalShards; i++) {
                    if (shardPresent[i]) {
                        int bytesRead = 0;
                        while (bytesRead < currentShardSize) {
                            int read = shardStreams[i].read(shards[i], bytesRead, 
                                                            currentShardSize - bytesRead);
                            if (read == -1) {
                                break;
                            }
                            bytesRead += read;
                        }
                        // If partial read, fill rest with zeros
                        for (int j = bytesRead; j < currentShardSize; j++) {
                            shards[i][j] = 0;
                        }
                    } else {
                        // Missing shard - will be reconstructed
                        shards[i] = new byte[currentShardSize];
                    }
                }
                
                // Decode missing shards if any
                reedSolomon.decodeMissing(shards, shardPresent, 0, currentShardSize);
                
                // Reconstruct data from data shards and write to output
                int dataWrittenFromBlock = 0;
                for (int i = 0; i < dataShards; i++) {
                    long remainingBytes = originalSize - bytesWritten;
                    int bytesToWrite = (int) Math.min(currentShardSize, remainingBytes);
                    
                    if (bytesToWrite <= 0) {
                        break;
                    }
                    
                    outputStream.write(shards[i], 0, bytesToWrite);
                    bytesWritten += bytesToWrite;
                    dataWrittenFromBlock += bytesToWrite;
                    
                    if (bytesWritten >= originalSize) {
                        break;
                    }
                }
            }
            
        } finally {
            // Close all shard streams
            for (InputStream stream : shardStreams) {
                if (stream != null) {
                    try {
                        stream.close();
                    } catch (IOException e) {
                        // Log but continue
                    }
                }
            }
        }
    }

    // Keep old methods for backward compatibility
    public byte[][] encode(byte[] data, int dataShards, int parityShards) {
        int storedSize = data.length + BYTES_IN_INT;
        int shardSize = getBytesInShard(dataShards, storedSize);
        int bufferSize = shardSize * dataShards;
        byte[] allBytes = new byte[bufferSize];
        
        ByteBuffer.wrap(allBytes).putInt(data.length);
        System.arraycopy(data, 0, allBytes, BYTES_IN_INT, data.length);
        
        int totalShards = dataShards + parityShards;
        byte[][] shards = new byte[totalShards][shardSize];
        
        for (int i = 0; i < dataShards; i++) {
            System.arraycopy(allBytes, i * shardSize, shards[i], 0, shardSize);
        }
        
        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        reedSolomon.encodeParity(shards, 0, shardSize);
        
        return shards;
    }

    public byte[] decode(byte[][] shards, int dataShards, int parityShards, int originalLength) {
        int totalShards = dataShards + parityShards;
        int shardSize = shards[0].length;
        
        boolean[] shardPresent = new boolean[totalShards];
        for (int i = 0; i < totalShards; i++) {
            shardPresent[i] = (shards[i] != null);
        }
        
        ReedSolomon reedSolomon = ReedSolomon.create(dataShards, parityShards);
        reedSolomon.decodeMissing(shards, shardPresent, 0, shardSize);
        
        byte[] allBytes = new byte[shardSize * dataShards];
        for (int i = 0; i < dataShards; i++) {
            System.arraycopy(shards[i], 0, allBytes, shardSize * i, shardSize);
        }
        
        int fileSize = ByteBuffer.wrap(allBytes).getInt();
        byte[] result = new byte[fileSize];
        System.arraycopy(allBytes, BYTES_IN_INT, result, 0, fileSize);
        
        return result;
    }
}
