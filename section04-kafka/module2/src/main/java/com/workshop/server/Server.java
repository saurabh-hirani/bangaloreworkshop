package com.workshop.server;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.common.Config;
import com.workshop.common.TopicAndPartition;
import com.workshop.partition.Partition;

import java.io.IOException;
import java.util.logging.Logger;

/**
 * Main broker server class.
 * For Module 2, this wraps the networking and API handling.
 */
public class Server {
    private static final Logger logger = Logger.getLogger(Server.class.getName());

    private final Config config;
    private final BrokerNetworkHandler networkHandler;
    private final SimpleKafkaApi kafkaApis;

    public Server(Config config, BrokerNetworkHandler networkHandler, SimpleKafkaApi kafkaApis) {
        this.config = config;
        this.networkHandler = networkHandler;
        this.kafkaApis = kafkaApis;
    }

    /**
     * Factory method to create a Server instance.
     */
    public static Server create(Config config) {
        SimpleKafkaApi kafkaApis = new SimpleKafkaApi();
        
        BrokerNetworkHandler networkHandler = new BrokerNetworkHandler(
            config.getBrokerId(),
            config.getHostName(),
            config.getPort(),
            kafkaApis
        );

        return new Server(config, networkHandler, kafkaApis);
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
}

