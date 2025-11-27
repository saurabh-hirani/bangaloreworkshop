package com.workshop.controller;

import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;
import org.I0Itec.zkclient.IZkChildListener;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Listener that detects new topic creation in the cluster.
 * 
 * This listener watches the /brokers/topics path in ZooKeeper. When a new
 * topic is created (by writing partition assignments to ZooKeeper), this
 * listener is notified.
 * 
 * The listener then:
 * 1. Identifies which topics are new
 * 2. Reads the partition assignments for new topics
 * 3. Asks the controller to assign partition leaders
 * 4. Propagates metadata to all brokers
 * 
 * Reference implementation: distrib-broker-java TopicChangeHandler
 */
public class TopicChangeListener implements IZkChildListener {
    private static final Logger logger = Logger.getLogger(TopicChangeListener.class.getName());

    private final ZookeeperClient zookeeperClient;
    private final ZkController controller;
    
    // Tracks all known topics to detect new ones
    private Set<String> allTopics = new HashSet<>();

    /**
     * Creates a new topic change listener.
     * 
     * @param zookeeperClient Client for reading topic metadata
     * @param controller The controller to notify of topic changes
     */
    public TopicChangeListener(ZookeeperClient zookeeperClient, ZkController controller) {
        this.zookeeperClient = zookeeperClient;
        this.controller = controller;
    }

    /**
     * Called by ZooKeeper when the children of /brokers/topics change.
     * 
     * This happens when:
     * - A new topic is created (partition assignments written to ZK)
     * - A topic is deleted (rare in Kafka)
     * 
     * @param parentPath The path being watched ("/brokers/topics")
     * @param currentChildren The current list of topic names
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * @Override
     * public void handleChildChange(String parentPath, List<String> currentChildren) {
     *     Set<String> newTopics = new HashSet<>(currentChildren);
     *     newTopics.removeAll(allTopics);
     * 
     *     Set<String> deletedTopics = new HashSet<>(allTopics);
     *     deletedTopics.removeAll(currentChildren);
     * 
     *     allTopics = new HashSet<>(currentChildren);
     * 
     *     newTopics.forEach(topicName -> {
     *         List<PartitionReplicas> replicas = zookeeperClient.getPartitionAssignmentsFor(topicName);
     *         controller.handleNewTopic(topicName, replicas);
     *     });
     * }
     */
    @Override
    public void handleChildChange(String parentPath, List<String> currentChildren) {
        // Handle null case first
        if (currentChildren == null) {
            currentChildren = List.of();
        }
        
        logger.info("Topic change detected at path " + parentPath + 
                   " with topics: " + String.join(",", currentChildren));
        
        // Find newly created topics
        Set<String> newTopics = new HashSet<>(currentChildren);
        newTopics.removeAll(allTopics);
        
        // Find deleted topics (less common)
        Set<String> deletedTopics = new HashSet<>(allTopics);
        deletedTopics.removeAll(currentChildren);
        
        // Update our cache of all topics
        allTopics = new HashSet<>(currentChildren);
        
        // Handle newly created topics
        newTopics.forEach(topicName -> {
            try {
                logger.info("New topic detected: " + topicName);
                
                // Read partition assignments from ZooKeeper
                // Note: This requires the topic metadata to be stored in ZK first
                // (Workshop Assignment 1 from Module 2)
                List<PartitionInfo> partitionInfos = zookeeperClient.getPartitionInfoForTopic(topicName);
                
                // Ask controller to assign leaders and propagate metadata
                controller.handleNewTopic(topicName, partitionInfos);
                
            } catch (UnsupportedOperationException e) {
                // Topic metadata storage not implemented yet (Workshop Assignment)
                logger.warning("Cannot handle new topic '" + topicName + 
                             "' - topic metadata storage not implemented. " +
                             "Complete Workshop Assignment 1 first.");
            } catch (Exception e) {
                logger.severe("Error handling new topic '" + topicName + "': " + e.getMessage());
                e.printStackTrace();
            }
        });
        
        // Handle deleted topics (optional for workshop)
        if (!deletedTopics.isEmpty()) {
            logger.info("Topics deleted: " + deletedTopics);
            // TODO: Handle topic deletion (optional)
        }
    }
}

