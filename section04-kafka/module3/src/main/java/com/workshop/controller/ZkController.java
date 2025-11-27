package com.workshop.controller;

import com.workshop.server.BrokerNetworkHandler;
import com.workshop.zookeeper.BrokerMetadata;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
            //TODO: call zookeeperClient.tryCreatingControllerPath(brokerId);
            //zookeeperClient.tryCreatingControllerPath(brokerId);
            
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
     * When a new topic is created:
     * 1. Read partition assignments from ZooKeeper
     * 2. Elect leaders for each partition
     * 3. Update metadata in ZooKeeper
     * 4. Notify all brokers of the new topic
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * def handleNewTopic(topic: String, replicas: List[PartitionReplicas]): Unit = {
     *   val partitions = replicas.map(r => new TopicAndPartition(topic, r.partitionId))
     *   partitionStateMachine.triggerOnlinePartitionStateChange(partitions)
     * }
     * 
     * @param topicName Name of the new topic
     * @param partitionInfos List of partition assignments (partitionId -> list of broker IDs)
     */
    public void handleNewTopic(String topicName, List<PartitionInfo> partitionInfos) {
        logger.info("Handling new topic: " + topicName + " with " + 
                   partitionInfos.size() + " partitions");
        
        for (PartitionInfo info : partitionInfos) {
            logger.info("  Partition " + info.partitionId() + " -> replicas: " + info.brokerIds());
        }
        
        // TODO: Module 3 Phase 3 - Elect partition leaders
        // For each partition:
        // 1. Select first available broker from replica list as leader
        // 2. Set ISR (in-sync replicas) to all replicas initially
        // 3. Write LeaderAndIsr info to ZooKeeper
        // 4. Send LeaderAndIsr request to elected leader
        // 5. Send UpdateMetadata request to all brokers
        
        logger.info("Topic " + topicName + " created successfully");
    }
}

