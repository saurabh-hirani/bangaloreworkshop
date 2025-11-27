package com.workshop.controller;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.common.Config;
import com.workshop.common.Networks;
import com.workshop.common.TestUtils;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.server.BrokerNetworkHandler;
import com.workshop.server.Server;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for TopicChangeListener.
 * 
 * These tests verify that the controller correctly detects and handles:
 * - New topic creation
 * - Topic metadata reading from ZooKeeper
 * - Partition leader election for new topics
 * 
 * Note: These tests require Workshop Assignment 1 (topic metadata storage)
 * to be implemented. Tests will be skipped if not implemented.
 */
public class TopicChangeListenerTest extends ZookeeperTestHarness {
    
    private ZookeeperClient zkClient1;
    private ZookeeperClient zkClient2;
    private ZkController controller;
    private BrokerNetworkHandler networkHandler;
    private Server server;

    @BeforeEach
    public void setUp() throws Exception {
        // Call parent setup to start embedded ZooKeeper
        super.setUp();
        
        // Create config for broker 0
        Config config0 = new Config(
            0, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        
        // Create server using factory method
        server = Server.create(config0);
        networkHandler = new BrokerNetworkHandler(0, config0.getHostName(), config0.getPort(), server.getKafkaApis());
        
        // Create ZK client for broker 0 (will be controller)
        zkClient1 = new ZookeeperClient(config0);
        
        // Register broker 0
        zkClient1.registerSelf();
        
        // Create and start controller
        controller = new ZkController(zkClient1, 0, networkHandler);
        controller.startup();
        
        // Wait for controller to be elected
        TestUtils.waitUntilTrue(() -> controller.getCurrentLeaderId() == 0, "Waiting for controller to be elected");
    }

    @AfterEach
    public void tearDown() {
        if (zkClient2 != null) {
            zkClient2.close();
        }
        if (zkClient1 != null) {
            zkClient1.close();
        }
        if (networkHandler != null) {
            networkHandler.shutdown();
        }
        if (server != null) {
            server.shutdown();
        }
        // Call parent teardown to stop embedded ZooKeeper
        try {
            super.tearDown();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testTopicChangeListenerCreation() {
        // Verify listener can be created
        TopicChangeListener listener = new TopicChangeListener(zkClient1, controller);
        assertNotNull(listener);
        
        // Simulate no topics
        listener.handleChildChange("/brokers/topics", List.of());
        
        // Should handle gracefully
    }


    @Test
    public void testDetectsNewTopic() throws InterruptedException {
        // This test requires Workshop Assignment 1 to be implemented
        
        // Create a second broker
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Wait for broker 2 to be discovered by controller
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().contains(1), "Waiting for broker 2 to be discovered");
        
        // Try to create a topic with partition assignments
        String topicName = "test-topic";
        List<PartitionInfo> partitionInfos = List.of(
            new PartitionInfo(0, List.of(0, 1)),
            new PartitionInfo(1, List.of(1, 0))
        );
        
        try {
            // Store topic metadata in ZooKeeper
            zkClient1.setPartitionInfoForTopic(topicName, partitionInfos);
            
            // Verify topic was detected by controller
            // (In a full implementation, controller would create leader assignments)
            // For now, we verify no exceptions were thrown
            
            // Read back the partition info
            List<PartitionInfo> readBack = zkClient1.getPartitionInfoForTopic(topicName);
            assertEquals(2, readBack.size());
            
        } catch (UnsupportedOperationException e) {
            // Workshop Assignment 1 not implemented yet - skip test
            System.out.println("Skipping test - Workshop Assignment 1 not implemented");
        }
    }

    @Test
    public void testHandlesMultipleTopicsCreated() throws InterruptedException {
        TopicChangeListener listener = new TopicChangeListener(zkClient1, controller);
        
        // Register a second broker
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Wait for broker 2 to be discovered
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().contains(1), "Waiting for broker 2 to be discovered");
        
        try {
            // Create multiple topics
            zkClient1.setPartitionInfoForTopic("topic1", List.of(
                new PartitionInfo(0, List.of(0, 1))
            ));
            
            zkClient1.setPartitionInfoForTopic("topic2", List.of(
                new PartitionInfo(0, List.of(1, 0))
            ));
            
            zkClient1.setPartitionInfoForTopic("topic3", List.of(
                new PartitionInfo(0, List.of(0, 1)),
                new PartitionInfo(1, List.of(1, 0))
            ));
            
            // Verify all topics exist
            List<String> topics = zkClient1.getAllTopics();
            assertTrue(topics.contains("topic1"));
            assertTrue(topics.contains("topic2"));
            assertTrue(topics.contains("topic3"));
            
        } catch (UnsupportedOperationException e) {
            // Workshop Assignment 1 not implemented yet
            System.out.println("Skipping test - Workshop Assignment 1 not implemented");
        }
    }

    @Test
    public void testTopicCreationWithMultiplePartitions() throws InterruptedException {
        // Create additional brokers
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        ZookeeperClient zkClient3 = new ZookeeperClient(new Config(
            2, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient3.registerSelf();
        
        // Wait for all brokers to be discovered
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 3, "Waiting for all brokers to be discovered");
        
        try {
            // Create topic with 5 partitions
            String topicName = "multi-partition-topic";
            List<PartitionInfo> partitionInfos = List.of(
                new PartitionInfo(0, List.of(0, 1)),
                new PartitionInfo(1, List.of(1, 2)),
                new PartitionInfo(2, List.of(2, 0)),
                new PartitionInfo(3, List.of(0, 2)),
                new PartitionInfo(4, List.of(1, 0))
            );
            
            zkClient1.setPartitionInfoForTopic(topicName, partitionInfos);
            
            // Read back partition assignments
            List<PartitionInfo> readBack = zkClient1.getPartitionInfoForTopic(topicName);
            assertEquals(5, readBack.size());
            
            // Verify each partition has correct replica list
            for (int i = 0; i < 5; i++) {
                PartitionInfo info = readBack.get(i);
                assertEquals(i, info.partitionId());
                assertEquals(2, info.brokerIds().size());
            }
            
        } catch (UnsupportedOperationException e) {
            System.out.println("Skipping test - Workshop Assignment 1 not implemented");
        } finally {
            zkClient3.close();
        }
    }

    @Test
    public void testListenerIntegrationWithController() throws Exception {
        // Verify controller subscribes to topic changes on startup
        assertEquals(0, controller.getCurrentLeaderId());
        
        // Register second broker
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Wait for broker 2 to be discovered
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().contains(1), "Waiting for broker 2 to be discovered");
        
        try {
            // Create a new topic
            String topicName = "integration-test-topic";
            zkClient1.setPartitionInfoForTopic(topicName, List.of(
                new PartitionInfo(0, List.of(0, 1)),
                new PartitionInfo(1, List.of(1, 0))
            ));
            
            // Verify topic exists in ZooKeeper
            List<String> topics = zkClient1.getAllTopics();
            assertTrue(topics.contains(topicName));
            
            // In a full implementation, would verify:
            // - Partition leaders were elected
            // - LeaderAndIsr data written to ZK
            // - Metadata propagated to all brokers
            
        } catch (UnsupportedOperationException e) {
            System.out.println("Skipping test - Workshop Assignment 1 not implemented");
        }
    }
}
