package com.workshop.partition;

import com.workshop.common.Config;
import com.workshop.common.TopicAndPartition;
import com.workshop.log.Log;

import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * A partition is a unit of parallelism in a distributed log.
 * Each partition is an ordered, immutable sequence of messages stored in a Log.
 * 
 * In Module 1, we keep it simple - wrapper around Log that stores binary key/value
 * and provides partition-specific metadata.
 */
public class Partition {
    private static final String LOG_FILE_SUFFIX = ".log";

    private final Config config;
    private final TopicAndPartition topicAndPartition;
    private final File logFile;
    private final Log log;

    /**
     * Creates a new partition for the given topic and partition number.
     * 
     * @param config Broker configuration
     * @param topicAndPartition Topic and partition identifier
     * @throws IOException if log file cannot be created
     */
    public Partition(Config config, TopicAndPartition topicAndPartition) throws IOException {
        this.config = config;
        this.topicAndPartition = topicAndPartition;
        
        // Create log file: {logDir}/{topic}-{partition}.log
        this.logFile = new File(
            config.getLogDirs().get(0),
            topicAndPartition.topic() + "-" + topicAndPartition.partition() + LOG_FILE_SUFFIX
        );
        
        this.log = new Log(logFile);
    }

    /**
     * Appends a message to this partition.
     * Delegates to the underlying log with raw bytes.
     *
     * @param key Message key bytes
     * @param message Message value bytes
     * @return The offset assigned to this message
     */
    public synchronized long append(byte[] key, byte[] message) {
        try {
            return log.append(key, message);
        } catch (IOException e) {
            throw new RuntimeException("Failed to append message to partition " + topicAndPartition, e);
        }
    }

    /**
     * Backward-compatible overload for tests and callers using Strings.
     */
    public synchronized long append(String key, String message) {
        return append(key.getBytes(), message.getBytes());
    }

    /**
     * Reads messages from this partition starting at the given offset.
     * 
     * @param startOffset The offset to start reading from
     * @param replicaId The ID of the replica making this request (-1 for consumers)
     * @return List of messages from startOffset to the end of the log
     */
    public synchronized List<Log.Message> read(long startOffset, int replicaId) {
        try {
            // For Module 1, ignore replicaId and just read to the end of the log
            long maxOffset = log.lastOffset();
            
            if (startOffset > maxOffset) {
                return List.of();
            }
            
            return log.read(startOffset, maxOffset);
        } catch (Exception e) {
            throw new RuntimeException("Failed to read from partition " + topicAndPartition, e);
        }
    }

    /**
     * Returns the log file backing this partition.
     * 
     * @return The log file
     */
    public File getLogFile() {
        return logFile;
    }

    /**
     * Returns the topic and partition identifier.
     * 
     * @return TopicAndPartition
     */
    public TopicAndPartition getTopicAndPartition() {
        return topicAndPartition;
    }
}

