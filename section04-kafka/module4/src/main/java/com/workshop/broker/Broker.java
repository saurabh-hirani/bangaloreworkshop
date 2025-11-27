package com.workshop.broker;

import com.workshop.common.Config;
import com.workshop.controller.ZkController;
import com.workshop.server.Server;
import com.workshop.zookeeper.BrokerMetadata;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;

import java.io.IOException;
import java.util.List;
import java.util.logging.Logger;

/**
 * Broker abstraction that wraps Server and provides a higher-level API.
 * 
 * In Module 2, the Broker introduces:
 * - ZooKeeper integration for broker registration
 * - Automatic broker discovery via ZooKeeper
 * - Ephemeral node management (auto-cleanup on crash/shutdown)
 * - Starting/stopping the broker
 * - Managing partitions (creating, registering)
 * - Encapsulating server and log management
 * 
 * This abstraction makes it clearer that the broker is the core component
 * that manages storage (via Log/Partition), networking (via Server), and
 * cluster membership (via ZooKeeper).
 */
public class Broker {
    private static final Logger logger = Logger.getLogger(Broker.class.getName());

    private final Config config;
    private final Server server;
    private final ZookeeperClient zkClient;
    private final ZkController controller;

    /**
     * Creates a new Broker with the given configuration.
     * 
     * Module 4: Now includes ZkController for partition leadership coordination
     * 
     * @param config Broker configuration (must include ZooKeeper connect string)
     */
    public Broker(Config config) {
        this.config = config;
        this.server = Server.create(config);
        this.zkClient = new ZookeeperClient(config);
        
        // Module 4: Create controller for this broker
        // Each broker has a controller that attempts election
        this.controller = new ZkController(
                zkClient,
                config.getBrokerId(),
                server.getSocketServer()
        );
    }

    /**
     * Starts the broker.
     * 
     * Module 4 startup sequence:
     * 1. Registers with ZooKeeper (creates ephemeral node)
     * 2. Starts network handler to accept requests
     * 3. Starts controller and attempts election
     */
    public void startup() {
        // Step 1: Register with ZooKeeper first so other brokers can discover us
        zkClient.registerSelf();
        
        // Step 2: Start accepting client requests
        server.startup();
        
        // Step 3: Start controller and attempt election
        // One broker will become the controller, others will be standby
        controller.startup();
        
        logger.info("Broker " + config.getBrokerId() + " started successfully at " + 
                   config.getHostName() + ":" + config.getPort() + 
                   " (Controller: " + (controller.getCurrentLeaderId() == config.getBrokerId() ? "YES" : "NO") + ")");
    }

    /**
     * Shuts down the broker.
     * 
     * Module 4 shutdown sequence:
     * 1. Shuts down controller
     * 2. Stops accepting new requests
     * 3. Closes ZooKeeper connection (ephemeral node is automatically deleted)
     */
    public void shutdown() {
        // Shutdown controller first
        if (controller != null) {
            controller.shutdown();
        }
        
        // Stop server
        server.shutdown();
        
        // Close ZooKeeper connection (ephemeral nodes auto-deleted)
        zkClient.close();
        
        logger.info("Broker " + config.getBrokerId() + " shutdown successfully");
    }

    /**
     * Creates a partition for a topic.
     * This is a convenience method that delegates to the underlying server.
     * 
     * @param topic The topic name
     * @param partition The partition number
     * @throws IOException if partition creation fails
     */
    public void createPartition(String topic, int partition) throws IOException {
        server.createPartition(topic, partition);
        logger.info("Broker " + config.getBrokerId() + " created partition [" + topic + "," + partition + "]");
    }

    /**
     * Creates multiple partitions for a topic.
     * 
     * @param topic The topic name
     * @param numPartitions The number of partitions to create
     * @throws IOException if partition creation fails
     */
    public void createTopic(String topic, int numPartitions) throws IOException {
        for (int i = 0; i < numPartitions; i++) {
            createPartition(topic, i);
        }
        logger.info("Broker " + config.getBrokerId() + " created topic '" + topic + 
                   "' with " + numPartitions + " partitions");
        
        // WORKSHOP ASSIGNMENT: Uncomment this line after implementing topic metadata storage
        // storeTopicMetadataInZooKeeper(topic, numPartitions);
    }

    /**
     * WORKSHOP ASSIGNMENT: Implement this method to store topic metadata in ZooKeeper.
     * 
     * This method should:
     * 1. Create a list of PartitionInfo objects (one per partition)
     * 2. For Module 2 (single broker), each partition is assigned to this broker only
     * 3. Call zkClient.setPartitionInfoForTopic() to store in ZooKeeper
     * 
     * @param topic The topic name
     * @param numPartitions Number of partitions
     * 
     * Reference implementation hint from distrib-broker-java:
     * 
     * In CreateTopicCommand.createTopic():
     * 
     * Set<PartitionReplicas> partitionReplicas =
     *         this.replicaAssigner.assignReplicasToBrokers(new ArrayList<>(brokerIds),
     *                 noOfPartitions,
     *                 replicationFactor);
     * zookeeperClient.setPartitionReplicasForTopic(topicName,
     *         new ArrayList<>(partitionReplicas));
     * 
     * For Module 2 (no replication yet), simplified version:
     * 
     * List<PartitionInfo> partitionInfos = new ArrayList<>();
     * for (int i = 0; i < numPartitions; i++) {
     *     // Assign each partition to this broker (no replication in Module 2)
     *     partitionInfos.add(new PartitionInfo(i, List.of(config.getBrokerId())));
     * }
     * zkClient.setPartitionInfoForTopic(topic, partitionInfos);
     */
    private void storeTopicMetadataInZooKeeper(String topic, int numPartitions) {
        // TODO: Implement this method as part of Workshop Assignment 1
        // Hint 1: Create a List<PartitionInfo> with one entry per partition
        // Hint 2: For Module 2, each partition should be assigned to this broker only
        // Hint 3: Call zkClient.setPartitionInfoForTopic(topic, partitionInfos)
        logger.info("WORKSHOP TODO: Store topic metadata for '" + topic +
                   "' with " + numPartitions + " partitions in ZooKeeper");
    }

    /**
     * Returns the broker configuration.
     * 
     * @return The configuration
     */
    public Config getConfig() {
        return config;
    }

    /**
     * Returns the underlying server.
     * Exposed for advanced use cases and testing.
     * 
     * @return The server
     */
    public Server getServer() {
        return server;
    }

    /**
     * Returns the ZooKeeper client.
     * Exposed for advanced use cases and testing.
     * 
     * @return The ZooKeeper client
     */
    public ZookeeperClient getZkClient() {
        return zkClient;
    }

    /**
     * Returns the broker ID.
     * 
     * @return The broker ID
     */
    public int getBrokerId() {
        return config.getBrokerId();
    }

    /**
     * Returns the broker's host:port address as a string.
     * 
     * @return The address string
     */
    public String getAddress() {
        return config.getHostName() + ":" + config.getPort();
    }

    /**
     * Returns the controller instance for this broker.
     * 
     * @return The ZkController
     */
    public ZkController getController() {
        return controller;
    }

    /**
     * Returns the list of alive brokers known to this broker.
     * This delegates to the server's SimpleKafkaApi which maintains
     * the metadata cache updated by UpdateMetadata requests.
     * 
     * @return List of alive broker metadata
     */
    public List<BrokerMetadata> getAliveBrokers() {
        return server.aliveBrokers();
    }
}

