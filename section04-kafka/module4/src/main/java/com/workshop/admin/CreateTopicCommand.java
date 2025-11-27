package com.workshop.admin;

import com.workshop.common.ReplicaAssigner;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;

import java.util.ArrayList;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Command to create a new topic with specified partitions and replication.
 * 
 * This class coordinates the topic creation process:
 * 1. Discovers available brokers from ZooKeeper
 * 2. Assigns partition replicas to brokers using ReplicaAssigner
 * 3. Stores the partition assignments in ZooKeeper
 * 
 * Once stored in ZooKeeper, the controller will:
 * - Detect the new topic via TopicChangeListener
 * - Elect leaders for each partition
 * - Notify all brokers of the new topic metadata
 * 
 * Reference implementation: distrib-broker-java CreateTopicCommand
 */
public class CreateTopicCommand {
    private static final Logger logger = Logger.getLogger(CreateTopicCommand.class.getName());

    private final ZookeeperClient zookeeperClient;
    private final ReplicaAssigner replicaAssigner;

    /**
     * Creates a CreateTopicCommand with specified ZooKeeper client and replica assigner.
     * 
     * @param zookeeperClient Client for ZooKeeper operations
     * @param replicaAssigner Strategy for assigning replicas to brokers
     */
    public CreateTopicCommand(ZookeeperClient zookeeperClient, 
                             ReplicaAssigner replicaAssigner) {
        this.zookeeperClient = zookeeperClient;
        this.replicaAssigner = replicaAssigner;
    }

    /**
     * Creates a CreateTopicCommand with default replica assigner.
     * 
     * @param zookeeperClient Client for ZooKeeper operations
     */
    public CreateTopicCommand(ZookeeperClient zookeeperClient) {
        this(zookeeperClient, new ReplicaAssigner());
    }

    /**
     * Creates a new topic with specified configuration.
     * 
     * Process:
     * 1. Get all registered brokers from ZooKeeper
     * 2. Validate parameters (enough brokers for replication factor)
     * 3. Use ReplicaAssigner to assign partitions to brokers
     * 4. Store partition assignments in ZooKeeper at /brokers/topics/{topicName}
     * 5. Controller will detect the change and elect partition leaders
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public void createTopic(String topicName, int noOfPartitions, int replicationFactor) {
     *     createTopicInZookeeper(topicName, noOfPartitions, replicationFactor);
     * }
     * 
     * private void createTopicInZookeeper(String topicName, int noOfPartitions, int replicationFactor) {
     *     Set<Integer> brokerIds = zookeeperClient.getAllBrokerIds();
     *     Set<PartitionReplicas> partitionReplicas =
     *             this.replicaAssigner.assignReplicasToBrokers(new ArrayList<>(brokerIds),
     *                     noOfPartitions,
     *                     replicationFactor);
     *     zookeeperClient.setPartitionReplicasForTopic(topicName,
     *             new ArrayList(partitionReplicas));
     * }
     * 
     * @param topicName Name of the topic to create
     * @param noOfPartitions Number of partitions for the topic
     * @param replicationFactor Number of replicas per partition
     * @throws IllegalArgumentException if parameters are invalid
     * @throws IllegalStateException if not enough brokers are available
     */
    public void createTopic(String topicName, int noOfPartitions, int replicationFactor) {
        logger.info("Creating topic '" + topicName + "' with " + noOfPartitions + 
                   " partitions and replication factor " + replicationFactor);
        
        createTopicInZookeeper(topicName, noOfPartitions, replicationFactor);
        
        logger.info("Topic '" + topicName + "' created successfully");
    }

    /**
     * Internal method to create topic metadata in ZooKeeper.
     * 
     * @param topicName Name of the topic
     * @param noOfPartitions Number of partitions
     * @param replicationFactor Replication factor
     */
    private void createTopicInZookeeper(String topicName, int noOfPartitions, int replicationFactor) {
        // Get all registered brokers
        Set<Integer> brokerIds = zookeeperClient.getAllBrokerIds();
        
        if (brokerIds.isEmpty()) {
            throw new IllegalStateException("No brokers are registered in the cluster");
        }
        
        if (replicationFactor > brokerIds.size()) {
            throw new IllegalArgumentException(
                "Replication factor (" + replicationFactor + ") cannot be larger than " +
                "number of available brokers (" + brokerIds.size() + ")"
            );
        }
        
        logger.info("Found " + brokerIds.size() + " available brokers: " + brokerIds);
        
        // Assign replicas to brokers
        Set<PartitionInfo> partitionAssignments = 
            replicaAssigner.assignReplicasToBrokers(
                new ArrayList<>(brokerIds),
                noOfPartitions,
                replicationFactor
            );
        
        // Log partition assignments
        logger.info("Partition assignments for topic '" + topicName + "':");
        partitionAssignments.forEach(info -> 
            logger.info("  Partition " + info.partitionId() + " -> " + info.brokerIds())
        );
        
        // Store in ZooKeeper
        zookeeperClient.setPartitionInfoForTopic(topicName, new ArrayList<>(partitionAssignments));
        
        logger.info("Stored partition assignments in ZooKeeper at /brokers/topics/" + topicName);
    }
}

