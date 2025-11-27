package com.workshop.controller;

import com.workshop.cluster.LeaderAndIsrRequest;
import com.workshop.cluster.LeaderAndReplicas;
import com.workshop.cluster.PartitionStateInfo;
import com.workshop.cluster.UpdateMetadataRequest;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.server.BrokerNetworkHandler;
import com.workshop.zookeeper.BrokerMetadata;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * ZooKeeper-based Controller for coordinating the cluster.
 * 
 * In a Kafka-like system, the controller is a special broker responsible for:
 * - Electing partition leaders
 * - Managing partition assignments
 * - Detecting broker failures and triggering re-elections
 * - Propagating metadata updates to all brokers
 * 
 * Only ONE broker in the cluster acts as the controller at any time.
 * Controller election uses ZooKeeper's atomic operations to prevent split-brain.
 */
public class ZkController {
    private static final Logger logger = Logger.getLogger(ZkController.class.getName());

    private final ZookeeperClient zookeeperClient;
    private final int brokerId;
    private final BrokerNetworkHandler socketServer;
    
    // Tracks which brokers are currently alive in the cluster
    private Set<BrokerMetadata> liveBrokers = new HashSet<>();
    
    // The ID of the current controller (-1 if no controller elected)
    private int currentLeader = -1;
    
    // Listeners for cluster changes (only active when this broker is controller)
    private BrokerChangeListener brokerChangeListener;
    private TopicChangeListener topicChangeListener;
    
    // Correlation ID for tracking requests to brokers
    private final AtomicInteger correlationId = new AtomicInteger(0);

    /**
     * Creates a new controller instance.
     * 
     * @param zookeeperClient Client for ZooKeeper operations
     * @param brokerId This broker's ID
     * @param socketServer Network handler for sending requests to other brokers
     */
    public ZkController(ZookeeperClient zookeeperClient, int brokerId, BrokerNetworkHandler socketServer) {
        this.zookeeperClient = zookeeperClient;
        this.brokerId = brokerId;
        this.socketServer = socketServer;
    }

    /**
     * Starts the controller and attempts election.
     * 
     * This is called during broker startup. The controller will:
     * 1. Subscribe to controller change notifications
     * 2. Attempt to become the controller
     */
    public void startup() {
        logger.info("Starting controller for broker " + brokerId);
        
        // Subscribe to controller changes (for when current controller fails)
        zookeeperClient.subscribeControllerChangeListener(this);
        
        // Try to become the controller
        elect();
    }

    /**
     * Attempts to elect this broker as the cluster controller.
     * 
     * Election process:
     * 1. Try to create an ephemeral node at /controller with this broker's ID
     * 2. If successful → this broker becomes the controller
     * 3. If node already exists → another broker is controller, read its ID
     * 
     * The ephemeral node ensures automatic failover:
     * - If controller crashes, the node is deleted
     * - Other brokers are notified and can re-elect
     * 
     * Reference implementation from distrib-broker-java ZkController.elect():
     * 
     * public void elect() {
     *     try {
     *         zookeeperClient.tryCreatingControllerPath(brokerId);
     *         this.currentLeader = brokerId;
     *         onBecomingLeader();
     *     } catch (ControllerExistsException e) {
     *         this.currentLeader = e.getControllerId();
     *     }
     * }
     */
    public void elect() {
        try {
            // Try to create /controller node with this broker's ID
            zookeeperClient.tryCreatingControllerPath(brokerId);
            
            // Success! This broker is now the controller
            this.currentLeader = brokerId;
            logger.info("Broker " + brokerId + " elected as controller");
            
            // Initialize controller responsibilities
            onBecomingLeader();
            
        } catch (ControllerExistsException e) {
            // Another broker is already the controller
            this.currentLeader = e.getControllerId();
            logger.info("Broker " + brokerId + " sees broker " + currentLeader + " as controller");
        }
    }

    /**
     * Called when this broker becomes the controller.
     * 
     * Responsibilities when becoming leader:
     * 1. Discover all live brokers in the cluster
     * 2. Subscribe to broker changes (joins/failures)
     * 3. Subscribe to topic changes (new topic creation)
     * 4. Initialize partition leadership for existing topics
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private void onBecomingLeader() {
     *     liveBrokers.addAll(zookeeperClient.getAllBrokers());
     *     zookeeperClient.subscribeTopicChangeListener(new TopicChangeListener(zookeeperClient, this));
     *     zookeeperClient.subscribeBrokerChangeListener(new BrokerChangeListener(this));
     * }
     */
    private void onBecomingLeader() {
        logger.info("Broker " + brokerId + " is becoming controller - initializing...");
        
        // 1. Discover all currently registered brokers
        liveBrokers.addAll(zookeeperClient.getAllBrokers());
        logger.info("Controller discovered " + liveBrokers.size() + " live brokers: " + 
                   liveBrokers.stream()
                             .map(b -> String.valueOf(b.id()))
                             .collect(Collectors.joining(", ")));
        
        // 2. Subscribe to topic changes (new topic creation)
        topicChangeListener = new TopicChangeListener(zookeeperClient, this);
        zookeeperClient.subscribeTopicChangeListener(topicChangeListener);
        logger.info("Controller subscribed to topic changes");
        
        // 3. Subscribe to broker changes (joins/failures)
        brokerChangeListener = new BrokerChangeListener(this);
        zookeeperClient.subscribeBrokerChangeListener(brokerChangeListener);
        logger.info("Controller subscribed to broker changes");
        
        // TODO: Module 3 Phase 3 - Initialize partition leadership for existing topics
        // This will be implemented when we add partition leader election
    }

    /**
     * Shuts down the controller.
     */
    public void shutdown() {
        logger.info("Shutting down controller for broker " + brokerId);
        // TODO: Cleanup resources if needed
    }

    /**
     * Returns the broker ID of the current controller.
     * 
     * @return Controller's broker ID, or -1 if no controller elected
     */
    public int getCurrentLeaderId() {
        return currentLeader;
    }

    /**
     * Returns this broker's ID.
     * 
     * @return This broker's ID
     */
    public int getBrokerId() {
        return brokerId;
    }

    /**
     * Returns the set of currently live brokers.
     * 
     * @return Set of live broker metadata
     */
    public Set<BrokerMetadata> getLiveBrokers() {
        return new HashSet<>(liveBrokers);
    }

    /**
     * Sets the current controller ID.
     * Called when we learn about a controller change from ZooKeeper.
     * 
     * @param controllerId The new controller's broker ID
     */
    public void setCurrent(int controllerId) {
        this.currentLeader = controllerId;
        logger.info("Controller changed to broker " + controllerId);
    }

    // ========================================================================
    // Broker Change Handling
    // ========================================================================

    /**
     * Returns the set of currently live broker IDs as tracked by the controller.
     * 
     * @return Set of live broker IDs
     */
    public Set<Integer> getCurrentLiveBrokerIds() {
        return liveBrokers.stream()
                .map(BrokerMetadata::id)
                .collect(Collectors.toSet());
    }

    /**
     * Processes newly added brokers that joined the cluster.
     * 
     * When new brokers join:
     * 1. Update the controller's cache of live brokers
     * 2. Log the new brokers
     * 3. (Future) Trigger partition rebalancing if needed
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * def processNewlyAddedBrokers(addedBrokerIds: Set[Int]): Unit = {
     *   addedBrokerIds.foreach(brokerId => {
     *     liveBrokers = liveBrokers + getBroker(brokerId)
     *   })
     * }
     * 
     * @param addedBrokerIds Set of newly added broker IDs
     */
    public void processNewlyAddedBrokers(Set<Integer> addedBrokerIds) {
        if (addedBrokerIds.isEmpty()) {
            return;
        }
        
        logger.info("Processing " + addedBrokerIds.size() + " newly added brokers: " + addedBrokerIds);
        
        // Fetch metadata for new brokers and add to live set
        for (Integer brokerId : addedBrokerIds) {
            BrokerMetadata broker = zookeeperClient.getBrokerInfo(brokerId);
            if (broker != null) {
                liveBrokers.add(broker);
                logger.info("Broker " + brokerId + " joined the cluster at " + 
                           broker.host() + ":" + broker.port());
            } else {
                logger.warning("Could not find metadata for new broker " + brokerId);
            }
        }
        
        // TODO: Module 3 Phase 3 - Trigger partition rebalancing if needed
        // This would be used to move partitions to new brokers for better load distribution
    }

    /**
     * Processes brokers that have been removed from the cluster (failed or shutdown).
     * 
     * When brokers fail:
     * 1. Update the controller's cache of live brokers
     * 2. Identify partitions that were led by the failed brokers
     * 3. Trigger leader re-election for affected partitions
     * 4. Propagate metadata updates to remaining brokers
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * def processRemovedBrokers(removedBrokerIds: Set[Int]): Unit = {
     *   removedBrokerIds.foreach(brokerId => {
     *     liveBrokers = liveBrokers.filter(b => b.id != brokerId)
     *   })
     *   // Trigger leader re-election for partitions that were on failed brokers
     *   partitionStateMachine.handleBrokerFailure(removedBrokerIds)
     * }
     * 
     * @param removedBrokerIds Set of removed broker IDs
     */
    public void processRemovedBrokers(Set<Integer> removedBrokerIds) {
        if (removedBrokerIds.isEmpty()) {
            return;
        }
        
        logger.warning("Processing " + removedBrokerIds.size() + " removed/failed brokers: " + removedBrokerIds);
        
        // Remove failed brokers from live set
        liveBrokers.removeIf(broker -> removedBrokerIds.contains(broker.id()));
        
        for (Integer brokerId : removedBrokerIds) {
            logger.warning("Broker " + brokerId + " has failed or left the cluster");
        }
        
        // TODO: Module 3 Phase 3 - Trigger partition leader re-election
        // Need to:
        // 1. Find all partitions that had the failed broker as leader
        // 2. Select new leaders from remaining replicas
        // 3. Update metadata in ZooKeeper
        // 4. Send LeaderAndIsr requests to new leaders
        // 5. Send UpdateMetadata requests to all brokers
    }

    // ========================================================================
    // Topic Change Handling
    // ========================================================================

    /**
     * Handles creation of a new topic.
     * 
     * When a new topic is created (Module 4):
     * 1. Read partition assignments from ZooKeeper (done by TopicChangeListener)
     * 2. For each partition, elect the first replica as leader
     * 3. Send LeaderAndIsr requests to all replicas (leaders and followers)
     * 
     * Reference implementation from distrib-broker-java ZkController.onNewTopicCreation():
     * 
     * public void onNewTopicCreation(String topicName, List<PartitionReplicas> partitionReplicas) {
     *     List<LeaderAndReplicas> leaderAndReplicas = selectLeaderAndFollowerBrokersForPartitions(topicName, partitionReplicas);
     *     sendLeaderAndReplicaRequestToAllLeadersAndFollowersForGivenPartition(leaderAndReplicas, partitionReplicas);
     *     sendUpdateMetadataRequestToAllLiveBrokers(leaderAndReplicas);
     * }
     * 
     * @param topicName Name of the new topic
     * @param partitionInfos List of partition assignments (partitionId -> list of broker IDs)
     */
    public void handleNewTopic(String topicName, List<PartitionInfo> partitionInfos) {
        logger.info("Controller handling new topic: " + topicName + " with " + 
                   partitionInfos.size() + " partitions");
        
        for (PartitionInfo info : partitionInfos) {
            logger.info("  Partition " + info.partitionId() + " -> replicas: " + info.brokerIds());
        }
        
        // Step 1: Select leaders for each partition
        // Leadership election strategy: first replica in the list becomes leader
        List<LeaderAndReplicas> leaderAndReplicasList = selectLeadersForPartitions(topicName, partitionInfos);
        
        // Step 2: Send LeaderAndIsr requests to all replicas (both leaders and followers)
        sendLeaderAndIsrRequestToReplicas(leaderAndReplicasList);
        
        // Step 3: Send UpdateMetadata requests to ALL brokers
        // This allows all brokers to know where partition leaders are located
        // so they can route client requests appropriately
        sendUpdateMetadataRequestToAllBrokers(leaderAndReplicasList);
        
        logger.info("Topic " + topicName + " created successfully with leader and metadata updates sent");
    }

    /**
     * Selects leaders for all partitions of a new topic.
     * 
     * Leadership election strategy:
     * - The first broker in the replica list becomes the leader
     * - All brokers in the replica list become the ISR (in-sync replicas)
     * 
     * Example:
     * Partition 0: replicas [1, 2, 3] → Leader: 1, ISR: [1, 2, 3]
     * Partition 1: replicas [2, 3, 1] → Leader: 2, ISR: [2, 3, 1]
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private List<LeaderAndReplicas> selectLeaderAndFollowerBrokersForPartitions(String topicName, List<PartitionReplicas> partitionReplicas) {
     *     return partitionReplicas.stream().map(p -> {
     *         int leaderBrokerId = p.brokerIds().get(0);
     *         List<Broker> replicaBrokers = p.brokerIds().stream().map(this::getBroker).collect(Collectors.toList());
     *         return new LeaderAndReplicas(new TopicAndPartition(topicName, p.getPartitionId()), 
     *                                      new PartitionInfo(leaderBrokerId, replicaBrokers));
     *     }).collect(Collectors.toList());
     * }
     * 
     * @param topicName The topic name
     * @param partitionInfos List of partition replica assignments
     * @return List of leader and replica assignments for each partition
     */
    private List<LeaderAndReplicas> selectLeadersForPartitions(String topicName, List<PartitionInfo> partitionInfos) {
        List<LeaderAndReplicas> leaderAndReplicasList = new ArrayList<>();
        
        for (PartitionInfo partitionInfo : partitionInfos) {
            int partitionId = partitionInfo.partitionId();
            List<Integer> replicaIds = partitionInfo.brokerIds();
            
            if (replicaIds.isEmpty()) {
                logger.warning("No replicas defined for partition " + partitionId + " of topic " + topicName);
                continue;
            }
            
            // Elect first replica as leader
            int leaderBrokerId = replicaIds.get(0);
            
            // Get broker metadata for all replicas
            List<BrokerMetadata> replicaBrokers = new ArrayList<>();
            for (Integer brokerId : replicaIds) {
                BrokerMetadata broker = getBroker(brokerId);
                if (broker != null) {
                    replicaBrokers.add(broker);
                } else {
                    logger.warning("Broker " + brokerId + " not found in live brokers");
                }
            }
            
            if (replicaBrokers.isEmpty()) {
                logger.warning("No live brokers found for partition " + partitionId + " of topic " + topicName);
                continue;
            }
            
            // Create partition state info
            TopicAndPartition topicAndPartition = new TopicAndPartition(topicName, partitionId);
            PartitionStateInfo stateInfo = new PartitionStateInfo(leaderBrokerId, replicaBrokers);
            LeaderAndReplicas leaderAndReplicas = new LeaderAndReplicas(topicAndPartition, stateInfo);
            
            leaderAndReplicasList.add(leaderAndReplicas);
            
            logger.info("Elected broker " + leaderBrokerId + " as leader for " + 
                       topicName + "-" + partitionId + " with replicas: " + replicaIds);
        }
        
        return leaderAndReplicasList;
    }

    /**
     * Gets broker metadata for a given broker ID.
     * 
     * @param brokerId The broker ID
     * @return Broker metadata, or null if not found
     */
    private BrokerMetadata getBroker(int brokerId) {
        return liveBrokers.stream()
                .filter(b -> b.id() == brokerId)
                .findFirst()
                .orElse(null);
    }

    /**
     * Sends LeaderAndIsr requests to all brokers that host replicas for the given partitions.
     * 
     * This is the critical step that enables replication:
     * - Each broker receives information about partitions it should host
     * - Each broker learns whether it's a leader or follower for each partition
     * - Leaders start accepting writes
     * - Followers start replicating from leaders
     * 
     * The controller groups partitions by broker to minimize network requests:
     * - Broker 1 might receive assignments for [topic1-0 (leader), topic1-1 (follower)]
     * - Broker 2 might receive assignments for [topic1-0 (follower), topic1-1 (leader)]
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void sendLeaderAndReplicaRequestToAllLeadersAndFollowersForGivenPartition(
     *         List<LeaderAndReplicas> leaderAndReplicas, List<PartitionReplicas> partitionReplicas) {
     *     Map<Broker, List<LeaderAndReplicas>> brokerToLeaderIsrRequest = new HashMap<>();
     *     
     *     for (LeaderAndReplicas lr : leaderAndReplicas) {
     *         for (Broker broker : lr.partitionStateInfo().allBrokers()) {
     *             brokerToLeaderIsrRequest.computeIfAbsent(broker, k -> new ArrayList<>()).add(lr);
     *         }
     *     }
     *     
     *     for (Map.Entry<Broker, List<LeaderAndReplicas>> entry : brokerToLeaderIsrRequest.entrySet()) {
     *         Broker broker = entry.getKey();
     *         List<LeaderAndReplicas> leaderAndReplicasList = entry.getValue();
     *         LeaderAndReplicaRequest leaderAndReplicaRequest = new LeaderAndReplicaRequest(leaderAndReplicasList);
     *         RequestOrResponse request = new RequestOrResponse(RequestKeys.LeaderAndIsrKey, 
     *                 JsonSerDes.serialize(leaderAndReplicaRequest), correlationId.getAndIncrement());
     *         socketServer.sendReceiveTcp(request, InetAddressAndPort.create(broker.host(), broker.port()));
     *     }
     * }
     * 
     * @param leaderAndReplicasList List of partition leadership assignments
     */
    private void sendLeaderAndIsrRequestToReplicas(List<LeaderAndReplicas> leaderAndReplicasList) {
        // Group partitions by broker
        // Each broker will receive all partition assignments it's involved in
        Map<BrokerMetadata, List<LeaderAndReplicas>> brokerToAssignments = new HashMap<>();
        
        for (LeaderAndReplicas leaderAndReplicas : leaderAndReplicasList) {
            PartitionStateInfo stateInfo = leaderAndReplicas.partitionStateInfo();
            
            // Add this partition assignment to all replicas (leader and followers)
            for (BrokerMetadata broker : stateInfo.allBrokers()) {
                brokerToAssignments
                        .computeIfAbsent(broker, k -> new ArrayList<>())
                        .add(leaderAndReplicas);
            }
        }
        
        // Send requests to each broker
        logger.info("Sending LeaderAndIsr requests to " + brokerToAssignments.size() + " brokers");
        
        for (Map.Entry<BrokerMetadata, List<LeaderAndReplicas>> entry : brokerToAssignments.entrySet()) {
            BrokerMetadata broker = entry.getKey();
            List<LeaderAndReplicas> assignments = entry.getValue();
            
            logger.info("Sending LeaderAndIsr request to broker " + broker.id() + " at " + 
                       broker.host() + ":" + broker.port() + " with " + assignments.size() + " partition assignments");
            
            // Create request
            LeaderAndIsrRequest request = new LeaderAndIsrRequest(assignments);
            RequestOrResponse requestOrResponse = new RequestOrResponse(
                    RequestKeys.LeaderAndIsrKey,
                    JsonSerDes.serialize(request),
                    correlationId.getAndIncrement()
            );
            
            // Send to broker
            try {
                InetAddressAndPort address = InetAddressAndPort.create(broker.host(), broker.port());
                socketServer.sendReceiveTcp(requestOrResponse, address);
                logger.info("Successfully sent LeaderAndIsr request to broker " + broker.id());
            } catch (Exception e) {
                logger.warning("Failed to send LeaderAndIsr request to broker " + broker.id() + ": " + e.getMessage());
            }
        }
        
        logger.info("Completed sending LeaderAndIsr requests to all brokers");
    }

    /**
     * Sends UpdateMetadata requests to all live brokers in the cluster.
     * 
     * Unlike LeaderAndIsr (sent only to replicas), UpdateMetadata is sent to ALL brokers
     * so that every broker knows:
     * - Which partitions exist
     * - Who is the leader for each partition
     * - Which brokers are alive
     * 
     * This enables:
     * 1. Client metadata requests: Any broker can tell clients who leads a partition
     * 2. Request routing: Brokers can redirect clients to the correct leader
     * 3. Cluster awareness: Every broker knows the cluster topology
     * 
     * Example:
     * - Topic "orders" created with 3 partitions
     * - Leaders: Broker 1, 2, 3
     * - Controller sends UpdateMetadata to ALL brokers (1, 2, 3, 4, 5, ...)
     * - Now Broker 4 (not a replica) knows where "orders-0" leader is
     * - When client asks Broker 4 "who leads orders-0?", it can answer "Broker 1"
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private void sendUpdateMetadataRequestToAllLiveBrokers(List<LeaderAndReplicas> leaderAndReplicas) {
     *     for (Broker broker : liveBrokers) {
     *         UpdateMetadataRequest updateMetadataRequest = new UpdateMetadataRequest(
     *                 new ArrayList<>(liveBrokers), leaderAndReplicas);
     *         RequestOrResponse request = new RequestOrResponse(RequestKeys.UpdateMetadataKey, 
     *                 JsonSerDes.serialize(updateMetadataRequest), correlationId.incrementAndGet());
     *         socketServer.sendReceiveTcp(request, InetAddressAndPort.create(broker.host(), broker.port()));
     *     }
     * }
     * 
     * @param leaderAndReplicasList List of partition leadership assignments
     */
    private void sendUpdateMetadataRequestToAllBrokers(List<LeaderAndReplicas> leaderAndReplicasList) {
        logger.info("Sending UpdateMetadata requests to all " + liveBrokers.size() + " live brokers");
        
        // Create the update metadata request
        // Contains: all alive brokers + all partition leadership info
        List<BrokerMetadata> aliveBrokersList = new ArrayList<>(liveBrokers);
        UpdateMetadataRequest updateMetadataRequest = new UpdateMetadataRequest(
                aliveBrokersList,
                leaderAndReplicasList
        );
        
        // Send to every broker in the cluster
        for (BrokerMetadata broker : liveBrokers) {
            logger.info("Sending UpdateMetadata request to broker " + broker.id() + " at " + 
                       broker.host() + ":" + broker.port() + 
                       " with " + leaderAndReplicasList.size() + " partition assignments");
            
            // Create request
            RequestOrResponse request = new RequestOrResponse(
                    RequestKeys.UpdateMetadataKey,
                    JsonSerDes.serialize(updateMetadataRequest),
                    correlationId.getAndIncrement()
            );
            
            // Send to broker
            try {
                InetAddressAndPort address = InetAddressAndPort.create(broker.host(), broker.port());
                socketServer.sendReceiveTcp(request, address);
                logger.info("Successfully sent UpdateMetadata request to broker " + broker.id());
            } catch (Exception e) {
                logger.warning("Failed to send UpdateMetadata request to broker " + broker.id() + ": " + e.getMessage());
            }
        }
        
        logger.info("Completed sending UpdateMetadata requests to all brokers");
    }
}

