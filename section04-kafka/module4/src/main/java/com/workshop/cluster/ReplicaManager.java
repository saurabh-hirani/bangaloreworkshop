package com.workshop.cluster;

import com.workshop.common.Config;
import com.workshop.common.TopicAndPartition;
import com.workshop.partition.Partition;
import com.workshop.zookeeper.BrokerMetadata;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

/**
 * Manages all partition replicas on this broker.
 * 
 * This is the core component that handles:
 * - Creating partitions as needed
 * - Making partitions leaders or followers
 * - Coordinating replication
 * 
 * When the controller sends a LeaderAndIsrRequest:
 * 1. ReplicaManager receives the request
 * 2. For each partition in the request:
 *    - If this broker is the leader → makeLeader()
 *    - If this broker is a follower → makeFollower()
 * 
 * Reference implementation: distrib-broker-java ReplicaManager
 */
public class ReplicaManager {
    private static final Logger logger = Logger.getLogger(ReplicaManager.class.getName());

    private final Config config;
    private final Map<TopicAndPartition, Partition> allPartitions = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    /**
     * Creates a ReplicaManager for this broker.
     * 
     * @param config Broker configuration
     */
    public ReplicaManager(Config config) {
        this.config = config;
    }

    /**
     * Makes this broker a follower for the given partition.
     * 
     * When a broker becomes a follower:
     * 1. Create the partition if it doesn't exist
     * 2. Start a ReplicaFetcherThread to replicate from the leader
     * 
     * The fetcher thread will continuously:
     * - Fetch new messages from the leader
     * - Append them to the local log
     * - Update the high watermark
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void makeFollower(TopicAndPartition topicAndPartition, Broker leader) {
     *     lock.lock();
     *     try {
     *         Partition partition = getOrCreatePartition(topicAndPartition);
     *         partition.makeFollower(leader);
     *     } finally {
     *         lock.unlock();
     *     }
     * }
     * 
     * @param topicAndPartition The partition to make a follower
     * @param leader The leader broker to replicate from
     */
    public void makeFollower(TopicAndPartition topicAndPartition, BrokerMetadata leader) {
        lock.lock();
        try {
            logger.info("Making broker " + config.getBrokerId() + " a FOLLOWER for partition " + 
                       topicAndPartition + " (leader: " + leader.id() + ")");
            
            Partition partition = getOrCreatePartition(topicAndPartition);
            partition.makeFollower(leader);
            
            logger.info("Broker " + config.getBrokerId() + " is now a FOLLOWER for partition " + topicAndPartition);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Makes this broker the leader for the given partition.
     * 
     * When a broker becomes a leader:
     * 1. Create the partition if it doesn't exist
     * 2. Initialize replica tracking (to calculate high watermark)
     * 3. Start accepting writes from producers
     * 4. Track follower progress for high watermark calculation
     * 
     * The high watermark represents the offset up to which all replicas
     * have successfully replicated. Only messages up to the high watermark
     * are visible to consumers.
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void makeLeader(TopicAndPartition topicAndPartition, PartitionInfo partitionInfo) {
     *     lock.lock();
     *     try {
     *         Partition partition = getOrCreatePartition(topicAndPartition);
     *         partition.makeLeader(partitionInfo);
     *     } finally {
     *         lock.unlock();
     *     }
     * }
     * 
     * @param topicAndPartition The partition to make a leader
     * @param partitionStateInfo The state info including all replicas
     */
    public void makeLeader(TopicAndPartition topicAndPartition, PartitionStateInfo partitionStateInfo) {
        lock.lock();
        try {
            logger.info("Making broker " + config.getBrokerId() + " a LEADER for partition " + topicAndPartition);
            
            Partition partition = getOrCreatePartition(topicAndPartition);
            partition.makeLeader(partitionStateInfo);
            
            logger.info("Broker " + config.getBrokerId() + " is now the LEADER for partition " + topicAndPartition);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Gets an existing partition or creates it if it doesn't exist.
     * 
     * This is called when:
     * - A LeaderAndIsrRequest arrives for a new partition
     * - A produce/fetch request arrives for an unknown partition
     * 
     * @param topicAndPartition The partition to get or create
     * @return The partition
     */
    public Partition getOrCreatePartition(TopicAndPartition topicAndPartition) {
        lock.lock();
        try {
            Partition partition = allPartitions.get(topicAndPartition);
            if (partition == null) {
                try {
                    partition = new Partition(config, topicAndPartition);
                    allPartitions.put(topicAndPartition, partition);
                    logger.info("Created new partition " + topicAndPartition + " on broker " + config.getBrokerId());
                } catch (IOException e) {
                    throw new RuntimeException("Failed to create partition " + topicAndPartition, e);
                }
            }
            return partition;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Gets an existing partition (does not create if missing).
     * 
     * @param topicAndPartition The partition to get
     * @return The partition, or null if it doesn't exist
     */
    public Partition getPartition(TopicAndPartition topicAndPartition) {
        lock.lock();
        try {
            return allPartitions.get(topicAndPartition);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns all partitions managed by this broker.
     * 
     * @return Map of topic-partitions to partitions
     */
    public Map<TopicAndPartition, Partition> getAllPartitions() {
        return new ConcurrentHashMap<>(allPartitions);
    }

    /**
     * Shuts down the replica manager and all partitions.
     */
    public void shutdown() {
        logger.info("Shutting down ReplicaManager");
        // TODO: Module 4 Phase 2 - Shutdown fetcher threads
        allPartitions.clear();
    }
}

