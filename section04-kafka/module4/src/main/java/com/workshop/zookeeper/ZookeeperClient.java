package com.workshop.zookeeper;

import com.workshop.common.Config;
import com.workshop.common.JsonSerDes;
import com.workshop.common.ZKStringSerializer;
import com.workshop.controller.ControllerExistsException;
import com.workshop.controller.ZkController;
import org.I0Itec.zkclient.IZkDataListener;
import org.I0Itec.zkclient.IZkStateListener;
import org.I0Itec.zkclient.ZkClient;
import org.I0Itec.zkclient.exception.ZkNoNodeException;
import org.I0Itec.zkclient.exception.ZkNodeExistsException;
import org.apache.zookeeper.Watcher;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Client for interacting with ZooKeeper.
 * 
 * In Module 2, this handles:
 * - Broker registration (creating ephemeral node at /brokers/ids/{brokerId})
 * - Automatic re-registration on session expiry
 * - Querying registered brokers
 * 
 * ZooKeeper paths used:
 * - /brokers/ids/{brokerId} - ephemeral node containing broker metadata
 */
public class ZookeeperClient {
    private static final Logger logger = Logger.getLogger(ZookeeperClient.class.getName());
    
    public static final String BrokerIdsPath = "/brokers/ids";
    public static final String BrokerTopicsPath = "/brokers/topics";
    public static final String ControllerPath = "/controller";

    private final ZkClient zkClient;
    private final Config config;

    /**
     * Creates a new ZooKeeper client.
     * 
     * @param config Broker configuration containing ZooKeeper connection string
     */
    public ZookeeperClient(Config config) {
        this.config = config;
        this.zkClient = new ZkClient(
            config.getZkConnect(), 
            config.getZkSessionTimeoutMs(), 
            config.getZkConnectionTimeoutMs(), 
            new ZKStringSerializer()
        );
        
        // Subscribe to session expiry events to re-register broker
        zkClient.subscribeStateChanges(new SessionExpireListener());
        
        logger.info("ZooKeeper client connected to " + config.getZkConnect());
    }

    /**
     * Registers this broker with ZooKeeper.
     * Creates an ephemeral node at /brokers/ids/{brokerId} with broker metadata.
     * The ephemeral node will be automatically deleted if the broker disconnects.
     */
    public void registerSelf() {
        BrokerMetadata broker = new BrokerMetadata(
            config.getBrokerId(), 
            config.getHostName(), 
            config.getPort()
        );
        registerBroker(broker);
        logger.info("Broker " + config.getBrokerId() + " registered with ZooKeeper");
    }

    /**
     * Registers a broker by creating an ephemeral node in ZooKeeper.
     * 
     * @param broker The broker metadata to register
     */
    public void registerBroker(BrokerMetadata broker) {
        String brokerPath = getBrokerPath(broker.id());
        String brokerData = JsonSerDes.toJson(broker);
        createEphemeralPath(zkClient, brokerPath, brokerData);
    }

    /**
     * Gets all registered broker IDs.
     * 
     * @return Set of broker IDs currently registered in ZooKeeper
     */
    public Set<Integer> getAllBrokerIds() {
        Set<String> brokerIds = new HashSet<>(zkClient.getChildren(BrokerIdsPath));
        Set<Integer> integerBrokerIds = new HashSet<>();
        for (String id : brokerIds) {
            integerBrokerIds.add(Integer.parseInt(id));
        }
        return integerBrokerIds;
    }

    /**
     * Gets all registered broker metadata.
     * 
     * @return Set of all broker metadata
     */
    public Set<BrokerMetadata> getAllBrokers() {
        Set<String> brokerIds = new HashSet<>(zkClient.getChildren(BrokerIdsPath));
        Set<BrokerMetadata> brokers = new HashSet<>();
        for (String idString : brokerIds) {
            int id = Integer.parseInt(idString);
            String data = zkClient.readData(getBrokerPath(id));
            brokers.add(JsonSerDes.fromJson(data.getBytes(), BrokerMetadata.class));
        }
        return brokers;
    }

    /**
     * Gets metadata for a specific broker.
     * 
     * @param brokerId The broker ID
     * @return The broker metadata
     */
    public BrokerMetadata getBrokerInfo(int brokerId) {
        String data = zkClient.readData(getBrokerPath(brokerId));
        return JsonSerDes.fromJson(data.getBytes(), BrokerMetadata.class);
    }

    /**
     * Closes the ZooKeeper client connection.
     */
    public void close() {
        zkClient.close();
        logger.info("ZooKeeper client disconnected");
    }

    /**
     * Creates an ephemeral node in ZooKeeper.
     * If parent directories don't exist, they are created first.
     */
    private void createEphemeralPath(ZkClient client, String path, String data) {
        try {
            client.createEphemeral(path, data);
        } catch (ZkNoNodeException e) {
            createParentPath(client, path);
            client.createEphemeral(path, data);
        }
    }

    /**
     * Creates a persistent node in ZooKeeper.
     * Persistent nodes survive broker restarts (unlike ephemeral nodes).
     * Used for storing topic metadata.
     */
    private void createPersistentPath(ZkClient client, String path, String data) {
        try {
            client.createPersistent(path, data);
        } catch (ZkNoNodeException e) {
            createParentPath(client, path);
            client.createPersistent(path, data);
        }
    }

    /**
     * Creates parent directories for a path if they don't exist.
     */
    private void createParentPath(ZkClient client, String path) {
        String parentDir = path.substring(0, path.lastIndexOf('/'));
        if (!parentDir.isEmpty()) {
            client.createPersistent(parentDir, true);
        }
    }

    /**
     * Returns the ZooKeeper path for a broker.
     */
    private String getBrokerPath(int id) {
        return BrokerIdsPath + "/" + id;
    }

    /**
     * Returns the ZooKeeper path for a topic.
     */
    private String getTopicPath(String topicName) {
        return BrokerTopicsPath + "/" + topicName;
    }

    // ========================================================================
    // WORKSHOP ASSIGNMENT: Topic Metadata Storage
    // ========================================================================
    // The methods below are skeleton implementations for storing topic metadata
    // in ZooKeeper. Students should implement these as part of Assignment 1.
    // 
    // Reference implementation: /Users/unmeshjoshi/work/distrib-broker-java
    // See: ZookeeperClient.setPartitionReplicasForTopic()
    // ========================================================================

    /**
     * WORKSHOP ASSIGNMENT: Implement this method to store topic partition assignments in ZooKeeper.
     * 
     * This should create a persistent node at /brokers/topics/{topicName} containing
     * a JSON array of PartitionInfo objects.
     * 
     * @param topicName The name of the topic
     * @param partitionInfos List of partition assignments (partitionId -> broker IDs)
     * 
     * Reference implementation from distrib-broker-java:
     *
     * public void setPartitionReplicasForTopic(String topicName,
     *                                          List<PartitionReplicas> partitionReplicas) {
     *     String topicsPath = getTopicPath(topicName);
     *     String topicsData = JsonSerDes.toJson(partitionReplicas);
     *     createPersistentPath(zkClient, topicsPath, topicsData);
     * }
     */
    public void setPartitionInfoForTopic(String topicName, List<PartitionInfo> partitionInfos) {
        String topicsPath = getTopicPath(topicName);
        String topicsData = JsonSerDes.toJson(partitionInfos);
        createPersistentPath(zkClient, topicsPath, topicsData);
    }

    /**
     * WORKSHOP ASSIGNMENT: Implement this method to retrieve topic partition assignments from ZooKeeper.
     * 
     * This should read the persistent node at /brokers/topics/{topicName} and
     * deserialize the JSON array of PartitionInfo objects.
     * 
     * @param topicName The name of the topic
     * @return List of partition assignments for the topic
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public List<PartitionReplicas> getPartitionAssignmentsFor(String topicName) {
     *     String partitionAssignmentsData = zkClient.readData(getTopicPath(topicName));
     *     return JsonSerDes.deserialize(partitionAssignmentsData.getBytes(),
     *             new TypeReference<List<PartitionReplicas>>() {});
     * }
     */
    public List<PartitionInfo> getPartitionInfoForTopic(String topicName) {
        String partitionAssignmentsData = zkClient.readData(getTopicPath(topicName));
        return JsonSerDes.fromJson(partitionAssignmentsData.getBytes(), 
                new com.fasterxml.jackson.core.type.TypeReference<List<PartitionInfo>>() {});
    }

    /**
     * Retrieves all topic names from ZooKeeper.
     * 
     * This lists all children under /brokers/topics/ path.
     * 
     * @return List of all topic names (empty list if no topics exist)
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public List<String> getTopics() {
     *     return zkClient.getChildren(BrokerTopicsPath);
     * }
     */
    public List<String> getAllTopics() {
        try {
            return zkClient.getChildren(BrokerTopicsPath);
        } catch (ZkNoNodeException e) {
            // Path doesn't exist yet - no topics have been created
            return new java.util.ArrayList<>();
        }
    }

    // ========================================================================
    // CONTROLLER ELECTION METHODS (Module 3)
    // ========================================================================

    /**
     * Attempts to create the controller node in ZooKeeper.
     * 
     * This method tries to create an ephemeral node at /controller containing
     * the broker ID. If successful, the calling broker becomes the controller.
     * If the node already exists, throws ControllerExistsException.
     * 
     * @param controllerId The broker ID attempting to become controller
     * @throws ControllerExistsException if a controller already exists
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void tryCreatingControllerPath(int controllerId) throws ControllerExistsException {
     *     try {
     *         createEphemeralPath(zkClient, ControllerPath,
     *                 String.valueOf(controllerId));
     *     } catch (ZkNodeExistsException e) {
     *         String existingControllerId = zkClient.readData(ControllerPath);
     *         throw new ControllerExistsException(Integer.parseInt(existingControllerId));
     *     }
     * }
     */
    public void tryCreatingControllerPath(int controllerId) throws ControllerExistsException {
        try {
            // Try to create ephemeral /controller node
            createEphemeralPath(zkClient, ControllerPath, String.valueOf(controllerId));
            logger.info("Successfully created controller path for broker " + controllerId);
            
        } catch (ZkNodeExistsException e) {
            // Node already exists - read the existing controller ID
            String existingControllerId = zkClient.readData(ControllerPath);
            logger.info("Controller path already exists with broker " + existingControllerId);
            throw new ControllerExistsException(Integer.parseInt(existingControllerId));
        }
    }

    /**
     * Subscribes to controller change notifications.
     * 
     * When the /controller node is deleted (controller failure), all brokers
     * are notified and can attempt re-election.
     * 
     * @param controller The controller instance to notify of changes
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void subscribeControllerChangeListener(ZkController controller) {
     *    zkClient.subscribeDataChanges(ControllerPath,
     *            new ControllerChangeListener(controller));
     * }
     */
    public void subscribeControllerChangeListener(ZkController controller) {
        zkClient.subscribeDataChanges(ControllerPath, new ControllerChangeListener(controller));
        logger.info("Subscribed to controller change notifications");
    }

    /**
     * Listener for controller changes.
     * 
     * This listener is triggered when:
     * - Controller data changes (rare)
     * - Controller node is deleted (controller failure)
     */
    class ControllerChangeListener implements IZkDataListener {
        private final ZkController controller;

        public ControllerChangeListener(ZkController controller) {
            this.controller = controller;
        }

        @Override
        public void handleDataChange(String dataPath, Object data) {
            // Controller ID changed (shouldn't happen normally)
            String existingControllerId = zkClient.readData(dataPath);
            controller.setCurrent(Integer.parseInt(existingControllerId));
            logger.warning("Controller changed via data update to broker " + existingControllerId);
        }

        @Override
        public void handleDataDeleted(String dataPath) {
            // Controller node deleted - controller failed!
            logger.warning("Controller node deleted - controller failed! Attempting re-election...");
            
            // Trigger re-election
            controller.elect();
            
            // If this broker became the new controller, handle leadership duties
            if (controller.getCurrentLeaderId() == controller.getBrokerId()) {
                logger.info("This broker elected as new controller after failure");
                // TODO: Module 3 Phase 3 - Re-elect partition leaders
                // controller.electNewLeaderForPartition();
            }
        }
    }

    /**
     * Subscribes to broker changes (joins/failures) in the cluster.
     * The listener will be notified whenever brokers join or leave.
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void subscribeBrokerChangeListener(IZkChildListener listener) {
     *     zkClient.subscribeChildChanges(BrokerIdsPath, listener);
     * }
     * 
     * @param listener The listener to notify of broker changes
     */
    public void subscribeBrokerChangeListener(org.I0Itec.zkclient.IZkChildListener listener) {
        zkClient.subscribeChildChanges(BrokerIdsPath, listener);
        logger.info("Subscribed to broker changes at " + BrokerIdsPath);
    }

    /**
     * Subscribes to topic changes (new topic creation) in the cluster.
     * The listener will be notified whenever new topics are created.
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void subscribeTopicChangeListener(IZkChildListener listener) {
     *     zkClient.subscribeChildChanges(BrokerTopicsPath, listener);
     * }
     * 
     * @param listener The listener to notify of topic changes
     */
    public void subscribeTopicChangeListener(org.I0Itec.zkclient.IZkChildListener listener) {
        zkClient.subscribeChildChanges(BrokerTopicsPath, listener);
        logger.info("Subscribed to topic changes at " + BrokerTopicsPath);
    }

    // ========================================================================

    /**
     * Listener that handles ZooKeeper session expiry.
     * When a session expires and a new one is established, the broker
     * must re-register itself since ephemeral nodes are deleted on session expiry.
     */
    class SessionExpireListener implements IZkStateListener {

        @Override
        public void handleStateChanged(Watcher.Event.KeeperState state) throws Exception {
            // ZkClient handles reconnection automatically
        }

        @Override
        public void handleNewSession() throws Exception {
            logger.warning("ZooKeeper session expired. Re-registering broker " + config.getBrokerId());
            registerSelf();
            logger.info("Broker " + config.getBrokerId() + " re-registered after session expiry");
        }

        @Override
        public void handleSessionEstablishmentError(Throwable error) {
            logger.severe("Failed to establish ZooKeeper session: " + error.getMessage());
        }
    }
}

