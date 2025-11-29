package com.bangaloreworkshop.section2;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ErasureEncodeTest {

    @Test
    public void testGetBytesInShard() {
        assertEquals(0, ErasureEncode.paddingBytes(1024, 4));
        assertEquals(3, ErasureEncode.paddingBytes(1001, 4));
    }

    @Test
    public void testEncodeCreatesShardFiles() throws Exception {
        ErasureEncode encode = new ErasureEncode();
        try (InputStream inputStream = readFile("BigBuckBunny_320x180.mp4")) {
            assertNotNull(inputStream, "Resource file not found");
            Result result = encode.encode(inputStream);
            assertEquals(encode.nDataShards + encode.nParityShards, result.shardFiles().size());
            for (ShardFile shardFile : result.shardFiles()) {
                assertTrue(Files.exists(shardFile.path()), "Shard file should exist");
            }
            deleteDirectory(result.directory());
        }
    }

    @Test
    public void decodeRecoversWhenShardsMissing() throws Exception {
        ErasureEncode encode = new ErasureEncode();
        byte[] original = readResourceBytes("BigBuckBunny_320x180.mp4");
        Result result;
        try (InputStream inputStream = new ByteArrayInputStream(original)) {
            result = encode.encode(inputStream);
        }

        System.out.println("File split into " + result);
        for (ShardFile shardFile : result.shardFiles()) {
            System.out.println("shardFile = " + shardFile);
        }
        //Following demonstrates the scenario that we lost a few servers/disks <= no. of parity shards.
        deleteShardFiles(result);
        //TODO:accept file name, so that the decoded file name can be derived from the source file name can be
        Path decodedFile = encode.decode(result.shardFiles(), result.totalSize(),
                result.noOfDataShards(), result.noOfParityShards());
        byte[] decoded = Files.readAllBytes(decodedFile);
        assertArrayEquals(original, decoded);
        System.out.println("decodedFilePath = " + decodedFile);
//        Files.deleteIfExists(decodedFile);
//        deleteDirectory(result.directory());
    }

    private static void deleteShardFiles(Result result) throws IOException {
        int shardsRemoved = 0;
        for (ShardFile shardFile : result.shardFiles()) {
            if (shardsRemoved == result.noOfParityShards()) {
                break;
            }
            Files.delete(shardFile.path());
            shardsRemoved++;
        }
    }

    private InputStream readFile(String name) {
        return getClass().getClassLoader()
                .getResourceAsStream(name);
    }

    private byte[] readResourceBytes(String name) throws IOException {
        try (InputStream inputStream = readFile(name)) {
            assertNotNull(inputStream, "Resource file not found");
            return inputStream.readAllBytes();
        }
    }

    private void deleteDirectory(Path directory) throws IOException {
        Files.walk(directory)
                .sorted((a, b) -> -a.compareTo(b))
                .forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                    }
                });
    }
}