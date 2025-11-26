package com.bangaloreworkshop.section2;

import com.backblaze.erasure.ReedSolomon;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Encodes a file by reading it in blocks and writing shards to separate files.
 * Similar to MinIO's putObject method.
 *
 * <p>ENCODING ALGORITHM:
 * <ol>
 *     <li>Read file in blocks (1MB blocks).</li>
 *     <li>For each block:
 *          <ol>
 *              <li>Calculate shard size using ceiling division to ensure equal-sized shards.
 *              If block is not divisible by N (data shards), padding is added.</li>
 *              <li>Split the padded block into N data shards (last shard may contain padding zeros).</li>
 *          </ol>
 *     </li>
 *     <li>Create M parity shards using Reed-Solomon encoding on the data shards.</li>
 *     <li>Write each shard (data + parity) to its corresponding shard file.</li>
 *     <li>Repeat steps 2-4 for all blocks in the file.</li>
 *     <li>Write metadata file containing: original file size, number of data shards, number of parity shards.</li>
 * </ol>
 *
 * <p>DECODING ALGORITHM:
 * <ol>
 *     <li>Read metadata file to get: original size, data shards count, parity shards count.</li>
 *     <li>Open input streams for all available shard files.</li>
 *     <li>Process blocks iteratively until all original data is reconstructed:
 *         <ol>
 *             <li>Calculate block size to read: min(BLOCK_SIZE, remainingBytes).</li>
 *             <li>Calculate shard size for this block (same as encoding).</li>
 *             <li>Read current block's shard data from all shard files simultaneously.</li>
 *             <li>Reconstruct missing shards using Reed-Solomon decoding.</li>
 *             <li>Write actual data bytes from data shards to output (excluding padding).</li>
 *         </ol>
 *     </li>
 *     <li>Close all shard file streams.</li>
 * </ol>
 */
public class ErasureEncode {
    private static final int BLOCK_SIZE = 1024 * 1024; // 1MB blocks, similar to MinIO
    int nDataShards = 4;
    int nParityShards = 3;

    public Result encode(InputStream inputStream) throws IOException {
        Path shardDirectory = Files.createTempDirectory("erasure-shards");
        List<ShardFileWriter> shardWriters = createShardWriters(shardDirectory, nDataShards + nParityShards);
        int totalBytes = 0;
        try {
            byte[] buffer = new byte[BLOCK_SIZE];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer)) > 0) {
                int bytesInShard = getBytesInShard(nDataShards, bytesRead);
                List<Shard> dataShards = partition(buffer, nDataShards, bytesInShard, bytesRead);
                List<Shard> parityShards = createParityShards(nParityShards, bytesInShard);
                computeParity(dataShards, parityShards, bytesInShard);
                writeShardsToFiles(shardWriters, dataShards, parityShards);
                totalBytes += bytesRead;
            }
        } finally {
            closeShardWriters(shardWriters);
        }
        List<ShardFile> shardFiles = shardWriters.stream()
                .map(ShardFileWriter::toShardFile)
                .toList();
        return new Result(shardDirectory, shardFiles, totalBytes, nDataShards, nParityShards);
    }

    private void computeParity(List<Shard> dataShards, List<Shard> parityShards, int bytesInShard) {
        int dataCount = dataShards.size();
        int totalShards = dataCount + parityShards.size();
        byte[][] shards = new byte[totalShards][bytesInShard];
        for (int i = 0; i < dataCount; i++) {
            shards[i] = dataShards.get(i).bytes();
        }
        for (int i = 0; i < parityShards.size(); i++) {
            shards[dataCount + i] = parityShards.get(i).bytes();
        }
        ReedSolomon reedSolomon = ReedSolomon.create(dataCount, parityShards.size());
        reedSolomon.encodeParity(shards, 0, bytesInShard);
    }

    private List<Shard> createParityShards(int noOfShards, int bytesInShard) {
        List<Shard> shards = new ArrayList<>();
        for (int i = 0; i < noOfShards; i++) {
            shards.add(new Shard(new byte[bytesInShard]));
        }
        return shards;
    }

    private List<ShardFileWriter> createShardWriters(Path shardDirectory, int shardCount) throws IOException {
        List<ShardFileWriter> writers = new ArrayList<>();
        for (int i = 0; i < shardCount; i++) {
            Path shardPath = shardDirectory.resolve(String.format("shard-%02d", i));
            writers.add(new ShardFileWriter(i, shardPath));
        }
        return writers;
    }

    private void writeShardsToFiles(List<ShardFileWriter> shardWriters,
                                    List<Shard> dataShards,
                                    List<Shard> parityShards) throws IOException {
        List<Shard> allShards = new ArrayList<>(dataShards);
        allShards.addAll(parityShards);
        for (int i = 0; i < allShards.size(); i++) {
            shardWriters.get(i).append(allShards.get(i).bytes());
        }
    }

    private void closeShardWriters(List<ShardFileWriter> shardWriters) {
        for (ShardFileWriter writer : shardWriters) {
            try {
                writer.close();
            } catch (IOException ignored) {
            }
        }
    }

    public Path decode(List<ShardFile> shardFiles, int totalSize, int dataShardCount,
                       int parityShardCounts) throws IOException {
        Path outputFile = Files.createTempFile("erasure-decoded", ".bin");
        decodeToFile(shardFiles, totalSize, dataShardCount, parityShardCounts, outputFile);
        return outputFile;
    }

    public void decodeToFile(List<ShardFile> shardFiles, int totalSize, int dataShardCount,
                             int parityShardCounts, Path outputFile) throws IOException {
        InputStream[] shardStreams = openShardStreams(shardFiles);
        boolean[] shardPresent = new boolean[shardFiles.size()];
        for (int i = 0; i < shardFiles.size(); i++) {
            shardPresent[i] = shardStreams[i] != null;
        }
        try (OutputStream outputStream = new BufferedOutputStream(Files.newOutputStream(outputFile))) {
            long bytesWritten = 0;
            while (bytesWritten < totalSize) {
                int bytesToRead = (int) Math.min(BLOCK_SIZE, totalSize - bytesWritten);
                int shardSize = getBytesInShard(dataShardCount, bytesToRead);
                byte[][] shards = new byte[shardFiles.size()][shardSize];
                for (int i = 0; i < shardFiles.size(); i++) {
                    if (shardStreams[i] != null) {
                        readShard(shardStreams[i], shards[i], shardSize);
                    } else {
                        shards[i] = new byte[shardSize];
                    }
                }
                ReedSolomon reedSolomon = ReedSolomon.create(dataShardCount, parityShardCounts);
                reedSolomon.decodeMissing(shards, shardPresent, 0, shardSize);
                bytesWritten += writeDecodedData(shards, dataShardCount, shardSize,
                        outputStream, totalSize - bytesWritten);
            }
        } finally {
            closeShardStreams(shardStreams);
        }
    }

    public List<Shard> partition(byte[] block, int noOfShards, int bytesInShard, int bytesRead) {
        List<Shard> shards = new ArrayList<>(noOfShards);
        for (int i = 0; i < noOfShards; i++) {
            Shard shard = new Shard(new byte[bytesInShard]);
            shard.write(block, i * bytesInShard, bytesRead);
            shards.add(shard);
        }
        return shards;
    }

    /**
     * Adds padding bytes to make sure data is accomodated in the sharded bytearray
     * when the size if not divisible by noOfShards.
     */
    static int getBytesInShard(int noOfShards, int bytesInBlock) {
        int bytesWithPadding = bytesInBlock + paddingBytes(bytesInBlock, noOfShards);
        //make the total bytes evenly divisible by number of shards.
        return bytesWithPadding / noOfShards;
    }

    static int paddingBytes(int bytesInBlock, int noOfShards) {
        int remainder = bytesInBlock % noOfShards;
        return remainder == 0 ? 0 : noOfShards - remainder;
    }

    private InputStream[] openShardStreams(List<ShardFile> shardFiles) throws IOException {
        InputStream[] streams = new InputStream[shardFiles.size()];
        for (int i = 0; i < shardFiles.size(); i++) {
            ShardFile shardFile = shardFiles.get(i);
            if (Files.exists(shardFile.path())) {
                streams[i] = new BufferedInputStream(Files.newInputStream(shardFile.path()));
            } else {
                streams[i] = null;
            }
        }
        return streams;
    }

    private void closeShardStreams(InputStream[] shardStreams) {
        for (InputStream stream : shardStreams) {
            if (stream != null) {
                try {
                    stream.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private void readShard(InputStream stream, byte[] shardBuffer, int shardSize) throws IOException {
        int bytesRead = 0;
        while (bytesRead < shardSize) {
            int read = stream.read(shardBuffer, bytesRead, shardSize - bytesRead);
            if (read == -1) {
                break;
            }
            bytesRead += read;
        }
        if (bytesRead < shardSize) {
            for (int i = bytesRead; i < shardSize; i++) {
                shardBuffer[i] = 0;
            }
        }
    }

    private long writeDecodedData(byte[][] shards, int dataShards, int shardSize,
                                  OutputStream outputStream, long remainingBytes) throws IOException {
        long bytesWritten = 0;
        for (int i = 0; i < dataShards; i++) {
            long bytesToWrite = Math.min(shardSize, remainingBytes - bytesWritten);
            if (bytesToWrite <= 0) {
                break;
            }
            outputStream.write(shards[i], 0, (int) bytesToWrite);
            bytesWritten += bytesToWrite;
        }
        return bytesWritten;
    }
}
