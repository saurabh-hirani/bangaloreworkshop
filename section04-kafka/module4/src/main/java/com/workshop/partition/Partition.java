package com.workshop.partition;

import com.workshop.api.ConsumeRequest;
import com.workshop.api.ConsumeResponse;
import com.workshop.cluster.PartitionStateInfo;
import com.workshop.common.Config;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.log.Log;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.zookeeper.BrokerMetadata;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.logging.Logger;

/**
 * A partition is a unit of parallelism in a distributed log.
 * Each partition is an ordered, immutable sequence of messages stored in a Log.
 * 
 * Module 4 adds replication:
 * - A partition can be a LEADER (accepts writes, tracks followers)
 * - A partition can be a FOLLOWER (replicates from leader)
 * - High watermark tracking for consistency
 * 
 * Reference implementation: distrib-broker-java Partition
 */
public class Partition {
    private static final Logger logger = Logger.getLogger(Partition.class.getName());
    private static final String LOG_FILE_SUFFIX = ".log";

    private final Config config;
    private final TopicAndPartition topicAndPartition;
    private final File logFile;
    private final Log log;
    
    // Replication state (Module 4)
    private volatile boolean isLeader = false;
    private volatile BrokerMetadata leaderBroker = null;
    private final Map<Integer, Long> replicaOffsets = new HashMap<>();
    private volatile long highWatermark = 0L;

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
            // For Module 2, ignore replicaId and just read to the end of the log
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

    // ========================================================================
    // REPLICATION METHODS (Module 4)
    // ========================================================================

    /**
     * Makes this partition a follower, replicating from the given leader.
     * 
     * When a partition becomes a follower:
     * 1. Mark itself as not the leader
     * 2. Record who the leader is
     * 3. Start replication (TODO: Add ReplicaFetcherThread in Phase 2)
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void makeFollower(Broker leader) {
     *     addFetcher(this.topicAndPartition, log.lastOffset(), leader);
     * }
     * 
     * @param leader The leader broker to replicate from
     */
    public synchronized void makeFollower(BrokerMetadata leader) {
        logger.info("Partition " + topicAndPartition + " on broker " + config.getBrokerId() + 
                   " becoming FOLLOWER (leader: broker " + leader.id() + ")");
        
        this.isLeader = false;
        this.leaderBroker = leader;
        
        // Module 4 Phase 2: Start replication from leader
        addFetcher(this.topicAndPartition, log.lastOffset(), leader);
        
        logger.info("Partition " + topicAndPartition + " is now a FOLLOWER, replicating from broker " + leader.id());
    }

    /**
     * Makes this partition the leader.
     * 
     * When a partition becomes a leader:
     * 1. Mark itself as the leader
     * 2. Initialize replica tracking for all replicas (including itself)
     * 3. Start tracking high watermark
     * 
     * The high watermark is the minimum offset replicated by all in-sync replicas.
     * Only messages up to the high watermark are visible to consumers.
     * 
     * Example:
     * Leader (this broker): offset 100
     * Follower 1: offset 95
     * Follower 2: offset 90
     * → High watermark = 90 (minimum of all)
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void makeLeader(PartitionInfo partitionInfo) {
     *     List<Broker> brokers = partitionInfo.allBrokers();
     *     for (Broker broker : brokers) {
     *         int brokerId = broker.id();
     *         updateLastReadOffsetAndHighWaterMark(brokerId, 0);
     *     }
     * }
     * 
     * @param partitionStateInfo State info including leader and all replicas
     */
    public synchronized void makeLeader(PartitionStateInfo partitionStateInfo) {
        logger.info("Partition " + topicAndPartition + " on broker " + config.getBrokerId() + 
                   " becoming LEADER");
        
        this.isLeader = true;
        this.leaderBroker = partitionStateInfo.getLeaderBroker();
        
        // Initialize replica tracking with all replicas at offset 0
        // This ensures high watermark calculation works correctly
        List<BrokerMetadata> allReplicas = partitionStateInfo.allBrokers();
        logger.info("Setting up replica tracking for " + allReplicas.size() + " replicas");
        
        for (BrokerMetadata broker : allReplicas) {
            int brokerId = broker.id();
            updateReplicaOffset(brokerId, 0);
            logger.info("Registered replica broker " + brokerId + " in tracking map");
        }
        
        logger.info("Partition " + topicAndPartition + " is now the LEADER with " + 
                   allReplicas.size() + " replicas");
    }

    /**
     * Updates the last read offset for a replica and recalculates high watermark.
     * 
     * The high watermark is the minimum offset across all replicas.
     * This method is called:
     * - By followers when they report their progress via fetch requests
     * - By the leader to update its own offset
     * 
     * @param replicaId The replica broker ID
     * @param offset The offset this replica has reached
     */
    public synchronized void updateReplicaOffset(int replicaId, long offset) {
        replicaOffsets.put(replicaId, offset);
        
        // Calculate new high watermark (minimum of all replica offsets)
        if (!replicaOffsets.isEmpty()) {
            long minOffset = Collections.min(replicaOffsets.values());
            if (minOffset > highWatermark) {
                highWatermark = minOffset;
                logger.info("Updated high watermark to " + highWatermark + " for partition " + 
                           topicAndPartition + " on broker " + config.getBrokerId());
            }
        }
    }

    /**
     * Returns the high watermark for this partition.
     * 
     * The high watermark is the offset up to which all replicas have replicated.
     * Only messages up to (but not including) the high watermark are visible to consumers.
     * 
     * @return The high watermark offset
     */
    public synchronized long highWatermark() {
        return highWatermark;
    }

    /**
     * Returns whether this partition is the leader.
     * 
     * @return true if this partition is the leader
     */
    public boolean isLeader() {
        return isLeader;
    }

    /**
     * Returns the leader broker for this partition.
     * 
     * @return The leader broker metadata
     */
    public BrokerMetadata getLeaderBroker() {
        return leaderBroker;
    }

    /**
     * Returns the last offset in the log.
     * 
     * @return The last offset
     */
    public synchronized long lastOffset() {
        return log.lastOffset();
    }

    // ========================================================================
    // REPLICATION: FETCHER THREAD MANAGEMENT
    // ========================================================================

    private final Map<BrokerAndFetcherId, ReplicaFetcherThread> fetcherThreadMap = new HashMap<>();

    /**
     * Adds a fetcher thread to replicate from a leader broker.
     * 
     * This method:
     * 1. Determines the fetcher ID for this partition (for parallel fetching)
     * 2. Creates or reuses a fetcher thread for the leader broker
     * 3. Adds this partition to the fetcher thread's work queue
     * 
     * @param topicAndPartition The partition to fetch
     * @param initialOffset The offset to start fetching from
     * @param leader The leader broker to fetch from
     */
    public void addFetcher(TopicAndPartition topicAndPartition, long initialOffset, BrokerMetadata leader) {
        ReplicaFetcherThread fetcherThread = null;
        BrokerAndFetcherId key = new BrokerAndFetcherId(leader, getFetcherId(topicAndPartition));

        if (fetcherThreadMap.containsKey(key)) {
            fetcherThread = fetcherThreadMap.get(key);
        } else {
            fetcherThread = createFetcherThread(key.fetcherId(), leader);
            fetcherThreadMap.put(key, fetcherThread);
            fetcherThread.start();
        }

        logger.info("Fetcher Map Size is = " + fetcherThreadMap.size());

        fetcherThread.addPartition(topicAndPartition, initialOffset);

        logger.info(String.format("Adding fetcher for partition [%s,%d], initOffset %d to broker %d with fetcherId %d",
                topicAndPartition.topic(), topicAndPartition.partition(),
                initialOffset, leader.id(), key.fetcherId()));
    }

    /**
     * Computes a fetcher ID for load balancing across multiple fetcher threads.
     */
    private int getFetcherId(TopicAndPartition topicAndPartition) {
        int numFetchers = 10;
        return Math.abs((topicAndPartition.topic().hashCode() + 31 * topicAndPartition.partition()) % numFetchers);
    }

    /**
     * Creates a new fetcher thread for replicating from a leader broker.
     */
    private ReplicaFetcherThread createFetcherThread(int fetcherId, BrokerMetadata leaderBroker) {
        return new ReplicaFetcherThread(
                String.format("ReplicaFetcherThread-%d-%d", fetcherId, leaderBroker.id()),
                leaderBroker,
                this,
                config
        );
    }

    /**
     * Record combining broker metadata and fetcher ID for thread pooling.
     */
    public record BrokerAndFetcherId(BrokerMetadata broker, int fetcherId) {
    }

    /**
     * Background thread that fetches messages from a leader partition.
     * 
     * This thread runs continuously and:
     * 1. Sends fetch requests to the leader
     * 2. Appends fetched messages to the local log
     * 3. Updates the follower's progress
     * 
     * The leader tracks follower progress and updates the high watermark accordingly.
     */
    class ReplicaFetcherThread extends Thread {
        private static final Logger logger = Logger.getLogger(ReplicaFetcherThread.class.getName());

        private final String threadName;
        private final BrokerMetadata leaderBroker;
        private final Partition partition;
        private final Config config;

        private final List<TopicAndPartition> topicPartitions = new ArrayList<>();
        private final java.util.concurrent.atomic.AtomicBoolean isRunning = new java.util.concurrent.atomic.AtomicBoolean(true);
        private final java.util.concurrent.atomic.AtomicInteger correlationId = new java.util.concurrent.atomic.AtomicInteger(0);
        private final com.workshop.network.SocketClient socketClient = new com.workshop.network.SocketClient();

        public ReplicaFetcherThread(String name, BrokerMetadata leaderBroker, Partition partition, Config config) {
            this.threadName = name;
            this.leaderBroker = leaderBroker;
            this.partition = partition;
            this.config = config;
            this.setName(name);
            this.setDaemon(true);  // Daemon thread so it doesn't prevent JVM shutdown
        }

        public void addPartition(TopicAndPartition topicAndPartition, long initialOffset) {
            topicPartitions.add(topicAndPartition);
        }

        public void shutdown() {
            isRunning.set(false);
            this.interrupt();
        }

        private void doWork() {
            try {
                if (!topicPartitions.isEmpty()) {
                    TopicAndPartition topicPartition = topicPartitions.get(0); // expect only one for now
                    
                    // Fetch messages from leader starting from our last offset + 1
                    ConsumeRequest consumeRequest = new ConsumeRequest(
                            topicPartition,
                            com.workshop.api.FetchIsolation.FetchLogEnd.toString(),
                            partition.lastOffset() + 1,
                            config.getBrokerId()  // Include replica ID so leader can track progress
                    );
                    
                    RequestOrResponse request = new RequestOrResponse(
                            RequestKeys.FetchKey,
                            JsonSerDes.serialize(consumeRequest),
                            correlationId.getAndIncrement()
                    );

                    // Send request to leader
                    com.workshop.network.InetAddressAndPort leaderAddress = com.workshop.network.InetAddressAndPort.create(
                            leaderBroker.host(),
                            leaderBroker.port()
                    );
                    
                    com.workshop.network.RequestOrResponse response = socketClient.sendReceiveTcp(request, leaderAddress);
                    
                    ConsumeResponse consumeResponse = JsonSerDes.deserialize(
                            response.getMessageBodyJson(),
                            ConsumeResponse.class
                    );

                    // Append fetched messages to our local log
                    for (com.workshop.api.Message m : consumeResponse.getMessages()) {
                        logger.info(String.format("Replicating message [key=%s, value=%s] for topic partition %s in broker %d",
                                new String(m.getKey()), new String(m.getValue()), topicPartition, config.getBrokerId()));
                        partition.append(m.getKey(), m.getValue());
                    }
                }
            } catch (java.io.IOException e) {
                logger.warning("Error fetching from leader: " + e.getMessage());
            } catch (Exception e) {
                logger.severe("Unexpected error in fetcher thread: " + e.getMessage());
                e.printStackTrace();
            }
        }

        @Override
        public void run() {
            logger.info("Starting " + threadName);
            try {
                while (isRunning.get()) {
                    doWork();
                    // Sleep for a random interval to avoid thundering herd
                    Thread.sleep(100 + new java.util.Random().nextInt(400));
                }
            } catch (InterruptedException e) {
                if (isRunning.get()) {
                    logger.warning("Fetcher thread interrupted unexpectedly");
                }
            } catch (Throwable e) {
                e.printStackTrace();
                if (isRunning.get()) {
                    logger.severe("Fatal error in fetcher thread: " + e.getMessage());
                }
            }
            logger.info("Stopped " + threadName);
        }
    }
}

