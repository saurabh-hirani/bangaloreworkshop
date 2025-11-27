package com.workshop.api;

import com.workshop.cluster.LeaderAndIsrRequest;
import com.workshop.cluster.LeaderAndReplicas;
import com.workshop.cluster.PartitionStateInfo;
import com.workshop.cluster.ReplicaManager;
import com.workshop.cluster.UpdateMetadataRequest;
import com.workshop.common.Config;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.log.Log;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.partition.Partition;
import com.workshop.zookeeper.BrokerMetadata;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * API handler for processing client and controller requests.
 * 
 * Module 2: Handles produce and fetch requests from clients
 * Module 4: Handles LeaderAndIsr requests from the controller
 * 
 * Reference implementation: distrib-broker-java SimpleKafkaApi
 */
public class SimpleKafkaApi {
    private static final Logger logger = Logger.getLogger(SimpleKafkaApi.class.getName());

    // Module 4: Use ReplicaManager instead of direct partition registry
    private final Config config;
    private final ReplicaManager replicaManager;
    
    // Backward compatibility: keep for Module 2-style access
    private final Map<TopicAndPartition, Partition> allPartitions = new ConcurrentHashMap<>();
    
    // Metadata cache (Module 4): Used to answer client metadata requests
    // Maps partition -> leadership info (who is leader, who are replicas)
    private final Map<TopicAndPartition, PartitionStateInfo> leaderCache = new ConcurrentHashMap<>();
    
    // List of all alive brokers in the cluster (updated via UpdateMetadata)
    private volatile List<BrokerMetadata> aliveBrokers = new ArrayList<>();

    /**
     * Creates a SimpleKafkaApi with ReplicaManager (Module 4).
     * 
     * @param config Broker configuration
     * @param replicaManager The replica manager for this broker
     */
    public SimpleKafkaApi(Config config, ReplicaManager replicaManager) {
        this.config = config;
        this.replicaManager = replicaManager;
    }

    /**
     * Creates a SimpleKafkaApi without ReplicaManager (Module 2 compatibility).
     * 
     * @deprecated Use constructor with ReplicaManager for Module 4
     */
    @Deprecated
    public SimpleKafkaApi() {
        this.config = null;
        this.replicaManager = null;
    }

    /**
     * Handles an incoming request and returns the response.
     * 
     * Module 2: Handles ProduceKey and FetchKey
     * Module 4: Also handles LeaderAndIsrKey and UpdateMetadataKey from controller
     * 
     * @param request The incoming request
     * @return The response
     */
    public RequestOrResponse handle(RequestOrResponse request) {
        switch (request.getRequestId()) {
            case RequestKeys.ProduceKey:
                return handleProduce(request);
            case RequestKeys.FetchKey:
                return handleFetch(request);
            case RequestKeys.LeaderAndIsrKey:
                return handleLeaderAndIsr(request);
            case RequestKeys.UpdateMetadataKey:
                return handleUpdateMetadata(request);
            case RequestKeys.GetMetadataKey:
                return handleGetMetadata(request);
            default:
                throw new IllegalArgumentException("Unknown request ID: " + request.getRequestId());
        }
    }

    /**
     * Handles a produce request by appending the message to the partition.
     * 
     * Module 4 Phase 2: Leader also updates its own replica offset after append.
     */
    private RequestOrResponse handleProduce(RequestOrResponse request) {
        ProduceRequest produceRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(), 
            ProduceRequest.class
        );

        // Get or create partition
        Partition partition = getOrCreatePartition(produceRequest.getTopicAndPartition());

        // Append message and get offset
        Message msg = produceRequest.getMessage();
        long offset = partition.append(msg.getKey(), msg.getValue());

        // Module 4 Phase 2: If this partition is a leader, update its own replica offset
        // The leader needs to track its own progress for high watermark calculation
        if (partition.isLeader()) {
            partition.updateReplicaOffset(config.getBrokerId(), offset);
            logger.info("Leader updated own offset to " + offset + " for partition " + 
                       produceRequest.getTopicAndPartition() + 
                       ", high watermark is now " + partition.highWatermark());
        }

        // Return response with offset
        ProduceResponse response = new ProduceResponse(offset);
        return new RequestOrResponse(
            RequestKeys.ProduceKey,
            JsonSerDes.serialize(response),
            request.getCorrelationId()
        );
    }

    /**
     * Handles a fetch request by reading messages from the partition.
     */
    private RequestOrResponse handleFetch(RequestOrResponse request) {
        ConsumeRequest consumeRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(),
            ConsumeRequest.class
        );

        // Get or create partition
        Partition partition = getOrCreatePartition(consumeRequest.getTopicAndPartition());

        // Read messages starting from the requested offset
        List<Log.Message> messages = partition.read(consumeRequest.getOffset(), consumeRequest.getReplicaId());

        // Convert to DTO list
        List<Message> dtoList = new ArrayList<>(messages.size());
        for (Log.Message m : messages) {
            dtoList.add(new Message(m.key, m.value));
        }

        // Module 4 Phase 2: If this is a fetch from a replica, update replica progress and high watermark
        if (consumeRequest.getReplicaId() != -1 && partition.isLeader()) {
            // The replica is asking for offset X, meaning it has everything up to X-1
            long replicaOffset = consumeRequest.getOffset() - 1;
            partition.updateReplicaOffset(consumeRequest.getReplicaId(), replicaOffset);
            
            logger.info("Updated replica " + consumeRequest.getReplicaId() + " offset to " + replicaOffset + 
                       " for partition " + consumeRequest.getTopicAndPartition() + 
                       ", high watermark is now " + partition.highWatermark());
        }

        // Return response with messages
        ConsumeResponse response = new ConsumeResponse(dtoList);
        return new RequestOrResponse(
            RequestKeys.FetchKey,
            JsonSerDes.serialize(response),
            request.getCorrelationId()
        );
    }

    /**
     * Gets an existing partition or creates a new one if it doesn't exist.
     * 
     * Module 4: Delegates to ReplicaManager if available, otherwise uses local map.
     */
    private Partition getOrCreatePartition(TopicAndPartition topicAndPartition) {
        // Module 4: If we have a ReplicaManager, use it (partitions created by LeaderAndIsr requests)
        if (replicaManager != null) {
            Partition partition = replicaManager.getPartition(topicAndPartition);
            if (partition == null) {
                throw new IllegalStateException(
                    "Partition " + topicAndPartition + " does not exist. " +
                    "It must be created via LeaderAndIsr request from controller first."
                );
            }
            return partition;
        }
        
        // Module 2/3: Fall back to local map for backwards compatibility
        return allPartitions.computeIfAbsent(topicAndPartition, tp -> {
            try {
                // For Module 2, we need Config - we'll handle this in Broker
                throw new UnsupportedOperationException(
                    "Partition must be registered before use. Call registerPartition() first."
                );
            } catch (Exception e) {
                throw new RuntimeException("Failed to create partition " + topicAndPartition, e);
            }
        });
    }

    /**
     * Registers a partition with the API handler.
     * This should be called during broker initialization.
     */
    public void registerPartition(Partition partition) {
        allPartitions.put(partition.getTopicAndPartition(), partition);
    }

    /**
     * Returns all registered partitions.
     */
    public Map<TopicAndPartition, Partition> getAllPartitions() {
        if (replicaManager != null) {
            return replicaManager.getAllPartitions();
        }
        return new ConcurrentHashMap<>(allPartitions);
    }

    // ========================================================================
    // MODULE 4: LEADERANDISR REQUEST HANDLING
    // ========================================================================

    /**
     * Handles a LeaderAndIsr request from the controller.
     * 
     * This is the critical request that enables replication:
     * - Controller sends this when a new topic is created
     * - Controller sends this when a leader fails and a new one is elected
     * - Each broker receives assignments for partitions it should host
     * 
     * For each partition assignment:
     * - If this broker is the leader → call replicaManager.makeLeader()
     * - If this broker is a follower → call replicaManager.makeFollower()
     * 
     * Reference implementation from distrib-broker-java SimpleKafkaApi:
     * 
     * case RequestKeys.LeaderAndIsrKey: {
     *     LeaderAndReplicaRequest leaderAndReplicasRequest = JsonSerDes.deserialize(
     *             request.getMessageBodyJson(), LeaderAndReplicaRequest.class);
     *     handleLeaderAndReplicas(leaderAndReplicasRequest.leadeReplicas());
     *     return CompletableFuture.completedFuture(new RequestOrResponse(RequestKeys.LeaderAndIsrKey,
     *             "".getBytes(), request.getCorrelationId()));
     * }
     * 
     * @param request The LeaderAndIsr request from controller
     * @return Empty response acknowledging receipt
     */
    private RequestOrResponse handleLeaderAndIsr(RequestOrResponse request) {
        logger.info("Broker " + config.getBrokerId() + " received LeaderAndIsr request");
        
        LeaderAndIsrRequest leaderAndIsrRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(),
            LeaderAndIsrRequest.class
        );
        
        handleLeaderAndReplicas(leaderAndIsrRequest.leaderReplicas());
        
        // Return empty response to acknowledge
        return new RequestOrResponse(
            RequestKeys.LeaderAndIsrKey,
            JsonSerDes.serialize(""),
            request.getCorrelationId()
        );
    }

    /**
     * Processes the leadership assignments for this broker.
     * 
     * For each partition assignment:
     * 1. Check if this broker is the leader for that partition
     * 2. If yes → make this partition a leader (accept writes, track followers)
     * 3. If no → make this partition a follower (replicate from leader)
     * 
     * Example:
     * Topic: orders, Partition: 0
     * Leader: Broker 1
     * Replicas: [Broker 1, Broker 2, Broker 3]
     * 
     * - Broker 1 receives this → calls makeLeader (becomes leader)
     * - Broker 2 receives this → calls makeFollower (starts replicating from Broker 1)
     * - Broker 3 receives this → calls makeFollower (starts replicating from Broker 1)
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void handleLeaderAndReplicas(List<LeaderAndReplicas> leaderReplicas) {
     *     for (LeaderAndReplicas leaderAndReplicas : leaderReplicas) {
     *         TopicAndPartition topicAndPartition = leaderAndReplicas.topicPartition();
     *         Broker leader = leaderAndReplicas.partitionStateInfo().getLeaderBroker();
     * 
     *         if (leader.id() == config.getBrokerId()) {
     *             replicaManager.makeLeader(topicAndPartition, leaderAndReplicas.partitionStateInfo());
     *         } else {
     *             replicaManager.makeFollower(topicAndPartition, leader);
     *         }
     *     }
     * }
     * 
     * @param leaderReplicas List of partition leadership assignments
     */
    public void handleLeaderAndReplicas(List<LeaderAndReplicas> leaderReplicas) {
        logger.info("Broker " + config.getBrokerId() + " handling LeaderAndIsr for " + 
                   leaderReplicas.size() + " partitions");
        
        for (LeaderAndReplicas leaderAndReplicas : leaderReplicas) {
            TopicAndPartition topicAndPartition = leaderAndReplicas.topicPartition();
            BrokerMetadata leader = leaderAndReplicas.partitionStateInfo().getLeaderBroker();
            
            logger.info("Processing partition " + topicAndPartition + 
                       " (leader: broker " + leader.id() + ")");
            
            if (leader.id() == config.getBrokerId()) {
                // This broker is the leader - accept writes
                logger.info("Broker " + config.getBrokerId() + " is LEADER for " + topicAndPartition);
                replicaManager.makeLeader(topicAndPartition, leaderAndReplicas.partitionStateInfo());
            } else {
                // This broker is a follower - replicate from leader
                logger.info("Broker " + config.getBrokerId() + " is FOLLOWER for " + topicAndPartition + 
                           " (replicating from broker " + leader.id() + ")");
                replicaManager.makeFollower(topicAndPartition, leader);
            }
        }
        
        logger.info("Broker " + config.getBrokerId() + " completed LeaderAndIsr processing");
    }

    // ========================================================================
    // MODULE 4: UPDATEMETADATA REQUEST HANDLING
    // ========================================================================

    /**
     * Handles an UpdateMetadata request from the controller.
     * 
     * This request updates this broker's metadata cache about the cluster:
     * - List of all alive brokers
     * - Which broker is the leader for each partition
     * 
     * This metadata cache is used to:
     * - Answer client metadata requests ("who leads partition X?")
     * - Route requests to the correct leader broker
     * - Know which brokers are available in the cluster
     * 
     * The controller sends UpdateMetadata to ALL brokers (not just replicas)
     * whenever there's a topology change:
     * - New topic created
     * - Leader fails and new leader elected
     * - Broker joins or leaves cluster
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * case RequestKeys.UpdateMetadataKey: {
     *     UpdateMetadataRequest updateMetadataRequest = JsonSerDes.deserialize(
     *             request.getMessageBodyJson(), UpdateMetadataRequest.class);
     *     
     *     aliveBrokers = new ArrayList<>(updateMetadataRequest.aliveBrokers());
     *     for (LeaderAndReplicas leaderReplica : updateMetadataRequest.leaderReplicas()) {
     *         leaderCache.put(leaderReplica.topicPartition(),
     *                 leaderReplica.partitionStateInfo());
     *     }
     *     return CompletableFuture.completedFuture(new RequestOrResponse(RequestKeys.UpdateMetadataKey,
     *             "".getBytes(), request.getCorrelationId()));
     * }
     * 
     * @param request The UpdateMetadata request from controller
     * @return Empty response acknowledging receipt
     */
    private RequestOrResponse handleUpdateMetadata(RequestOrResponse request) {
        logger.info("Broker " + config.getBrokerId() + " received UpdateMetadata request");
        
        UpdateMetadataRequest updateMetadataRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(),
            UpdateMetadataRequest.class
        );
        
        // Update list of alive brokers
        aliveBrokers = new ArrayList<>(updateMetadataRequest.aliveBrokers());
        logger.info("Updated alive brokers list: " + aliveBrokers.size() + " brokers");
        
        // Update partition leadership cache
        for (LeaderAndReplicas leaderReplica : updateMetadataRequest.leaderReplicas()) {
            TopicAndPartition tp = leaderReplica.topicPartition();
            PartitionStateInfo stateInfo = leaderReplica.partitionStateInfo();
            
            leaderCache.put(tp, stateInfo);
            
            logger.info("Updated metadata for " + tp + " -> leader: broker " + 
                       stateInfo.leaderBrokerId());
        }
        
        logger.info("Broker " + config.getBrokerId() + " completed UpdateMetadata processing. " +
                   "Metadata cache now has " + leaderCache.size() + " partitions");
        
        // Return empty response to acknowledge
        return new RequestOrResponse(
            RequestKeys.UpdateMetadataKey,
            JsonSerDes.serialize(""),
            request.getCorrelationId()
        );
    }

    /**
     * Gets the cached metadata for a partition.
     * 
     * @param topicAndPartition The partition to query
     * @return The partition state info, or null if not cached
     */
    public PartitionStateInfo getPartitionMetadata(TopicAndPartition topicAndPartition) {
        return leaderCache.get(topicAndPartition);
    }

    /**
     * Gets the list of all alive brokers known to this broker.
     * 
     * @return List of alive brokers
     */
    public List<BrokerMetadata> getAliveBrokers() {
        return new ArrayList<>(aliveBrokers);
    }

    // ========================================================================
    // MODULE 4: GET METADATA REQUEST HANDLING
    // ========================================================================

    /**
     * Handles a GetMetadata request from a client (producer or consumer).
     * 
     * Clients use this to discover:
     * - How many partitions a topic has
     * - Who is the leader for each partition
     * - Which broker to send produce/fetch requests to
     * 
     * The broker responds with cached metadata from UpdateMetadata requests.
     * This is why UpdateMetadata is sent to ALL brokers - so any broker can
     * answer metadata questions.
     * 
     * Example:
     * - Producer wants to write to topic "orders"
     * - Producer sends GetMetadata("orders") to any broker
     * - Broker responds: "orders" has 3 partitions, leaders are [1, 2, 3]
     * - Producer can now send messages directly to the right leader
     * 
     * @param request The GetMetadata request from client
     * @return TopicMetadataResponse with partition and leader information
     */
    private RequestOrResponse handleGetMetadata(RequestOrResponse request) {
        logger.info("Broker " + config.getBrokerId() + " received GetMetadata request");
        
        TopicMetadataRequest metadataRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(),
            TopicMetadataRequest.class
        );
        
        String topicName = metadataRequest.getTopicName();
        logger.info("Client requesting metadata for topic: " + topicName);
        
        // Filter cached metadata for the requested topic
        Map<TopicAndPartition, PartitionStateInfo> topicPartitions = new HashMap<>();
        for (Map.Entry<TopicAndPartition, PartitionStateInfo> entry : leaderCache.entrySet()) {
            if (entry.getKey().topic().equals(topicName)) {
                topicPartitions.put(entry.getKey(), entry.getValue());
            }
        }
        
        logger.info("Found metadata for " + topicPartitions.size() + " partitions of topic " + topicName);
        
        // Create response
        TopicMetadataResponse response = new TopicMetadataResponse(topicPartitions);
        
        return new RequestOrResponse(
            RequestKeys.GetMetadataKey,
            JsonSerDes.serialize(response),
            request.getCorrelationId()
        );
    }
}

