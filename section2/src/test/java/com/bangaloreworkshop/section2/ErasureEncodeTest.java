package com.bangaloreworkshop.section2;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ErasureEncodeTest {

    @Test
    public void testGetBytesInShard() {
        ErasureEncode encode = new ErasureEncode();
        assertEquals(0, encode.paddingBytes(1024, 4));
        assertEquals(3, encode.paddingBytes(1001, 4));
    }

    @Test
    public void splitsAndEncodesFile() throws Exception {
        //read a file.
        InputStream inputStream = getClass().getClassLoader()
                .getResourceAsStream("BigBuckBunny_320x180.mp4");
        assertNotNull(inputStream, "Resource file not found");
        
        byte[] fileData = inputStream.readAllBytes();
        inputStream.close();
        
        //send to encoder
        ErasureEncode encoder = new ErasureEncode();
        int dataShards = 4;
        int parityShards = 2;
        byte[][] shards = encoder.encode(fileData, dataShards, parityShards);
        
        //check if the file is split into given number of data and parity shards
        assertEquals(dataShards + parityShards, shards.length);
        
        //read the parts and construct the file again.
        byte[] reconstructed = encoder.decode(shards, dataShards, parityShards, fileData.length);
        assertArrayEquals(fileData, reconstructed);
    }

    @Test
    public void encodesFileToShardsAndDecodes() throws Exception {
        // Read a file from resources
        InputStream inputStream = getClass().getClassLoader()
                .getResourceAsStream("BigBuckBunny_320x180.mp4");
        assertNotNull(inputStream, "Resource file not found");
        
        // Read original file data for verification
        byte[] originalData = inputStream.readAllBytes();
        inputStream.close();
        
        // Re-open stream for encoding
        inputStream = getClass().getClassLoader()
                .getResourceAsStream("BigBuckBunny_320x180.mp4");
        
        // Setup output directory for shards
        Path outputDir = Files.createTempDirectory("erasure-shards");
        String fileName = "video";
        
        // Encode file to shards (MinIO-style block-based encoding)
        ErasureEncode encoder = new ErasureEncode();
        int dataShards = 4;
        int parityShards = 2;
        long bytesEncoded = encoder.encodeToFiles(inputStream, outputDir, fileName, 
                                                  dataShards, parityShards);
        inputStream.close();
        
        // Verify shard files were created
        assertEquals(originalData.length, bytesEncoded);
        for (int i = 0; i < dataShards + parityShards; i++) {
            Path shardFile = outputDir.resolve(fileName + "." + i);
            assertTrue(Files.exists(shardFile), "Shard file " + i + " should exist");
        }
        assertTrue(Files.exists(outputDir.resolve(fileName + ".metadata")), 
                  "Metadata file should exist");
        
        // Decode from shard files
        ByteArrayOutputStream decodedStream = new ByteArrayOutputStream();
        encoder.decodeFromFiles(outputDir, fileName, decodedStream);
        byte[] decodedData = decodedStream.toByteArray();
        
        // Verify reconstructed data matches original
        assertEquals(originalData.length, decodedData.length);
        assertArrayEquals(originalData, decodedData);
        
        // Cleanup
        Files.walk(outputDir)
             .sorted((a, b) -> -a.compareTo(b))
             .forEach(path -> {
                 try {
                     Files.delete(path);
                 } catch (Exception e) {
                     // Ignore
                 }
             });
    }
}