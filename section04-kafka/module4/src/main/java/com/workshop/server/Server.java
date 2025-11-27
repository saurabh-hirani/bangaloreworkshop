package com.workshop.server;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.cluster.ReplicaManager;
import com.workshop.common.Config;
import com.workshop.common.TopicAndPartition;
import com.workshop.controller.ZkController;
import com.workshop.partition.Partition;
import com.workshop.zookeeper.BrokerMetadata;

import java.io.IOException;
import java.util.List;
import java.util.logging.Logger;

/**
 * Main broker server class.
 * For Module 4, this wraps the networking and API handling.
 */
public class Server {
    private static final Logger logger = Logger.getLogger(Server.class.getName());

    private final Config config;
    private final BrokerNetworkHandler networkHandler;
    private final SimpleKafkaApi kafkaApis;
    private final ReplicaManager replicaManager;

    public Server(Config config, BrokerNetworkHandler networkHandler, SimpleKafkaApi kafkaApis, ReplicaManager replicaManager) {
        this.config = config;
        this.networkHandler = networkHandler;
        this.kafkaApis = kafkaApis;
        this.replicaManager = replicaManager;
    }

    /**
     * Factory method to create a Server instance with full Module 4 support.
     */
    public static Server create(Config config) {
        // Create ReplicaManager for handling partition replication
        ReplicaManager replicaManager = new ReplicaManager(config);
        
        // Create API handler with ReplicaManager
        SimpleKafkaApi kafkaApis = new SimpleKafkaApi(config, replicaManager);
        
        // Create network handler
        BrokerNetworkHandler networkHandler = new BrokerNetworkHandler(
            config.getBrokerId(),
            config.getHostName(),
            config.getPort(),
            kafkaApis
        );

        return new Server(config, networkHandler, kafkaApis, replicaManager);
    }

    /**
     * Starts the server.
     */
    public void startup() {
        networkHandler.startup();
        logger.info("Server " + config.getBrokerId() + " started on " + 
                   config.getHostName() + ":" + config.getPort());
    }

    /**
     * Shuts down the server.
     */
    public void shutdown() {
        networkHandler.shutdown();
        logger.info("Server " + config.getBrokerId() + " shutdown complete");
    }

    /**
     * Creates and registers a partition with the server.
     * This is needed since we don't have automatic partition creation yet.
     */
    public void createPartition(String topic, int partition) throws IOException {
        TopicAndPartition topicAndPartition = new TopicAndPartition(topic, partition);
        Partition p = new Partition(config, topicAndPartition);
        kafkaApis.registerPartition(p);
        logger.info("Created partition: " + topicAndPartition);
    }

    public Config getConfig() {
        return config;
    }

    public SimpleKafkaApi getKafkaApis() {
        return kafkaApis;
    }

    /**
     * Returns the network handler (socket server).
     * Used by ZkController to send requests to other brokers.
     * 
     * @return The BrokerNetworkHandler
     */
    public BrokerNetworkHandler getSocketServer() {
        return networkHandler;
    }

    /**
     * Returns the list of alive brokers known to this server.
     * Delegates to the API handler's metadata cache.
     * 
     * @return List of alive brokers
     */
    public List<BrokerMetadata> aliveBrokers() {
        return kafkaApis.getAliveBrokers();
    }

    /**
     * Returns the controller instance.
     * Note: In Module 4, controller is managed by Broker, not Server.
     * This method exists for backward compatibility but will return null.
     * Use Broker.getController() instead.
     * 
     * @return null (controller is at Broker level)
     * @deprecated Use Broker.getController() instead
     */
    @Deprecated
    public ZkController getController() {
        return null; // Controller is managed at Broker level in Module 4
    }

    /**
     * Returns the ReplicaManager.
     * 
     * @return The ReplicaManager
     */
    public ReplicaManager getReplicaManager() {
        return replicaManager;
    }
}

