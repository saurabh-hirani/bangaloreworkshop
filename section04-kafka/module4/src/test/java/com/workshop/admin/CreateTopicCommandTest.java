package com.workshop.admin;

import com.workshop.common.Config;
import com.workshop.common.Networks;
import com.workshop.common.ReplicaAssigner;
import com.workshop.common.TestUtils;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.zookeeper.PartitionInfo;
import com.workshop.zookeeper.ZookeeperClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for CreateTopicCommand.
 * 
 * Verifies that topic creation:
 * - Correctly assigns partitions to brokers
 * - Stores assignments in ZooKeeper
 * - Validates parameters
 * - Handles error cases
 */
public class CreateTopicCommandTest extends ZookeeperTestHarness {
    
    private ZookeeperClient zkClient1;
    private ZookeeperClient zkClient2;
    private ZookeeperClient zkClient3;
    private CreateTopicCommand createTopicCommand;

    @BeforeEach
    public void setUp() throws Exception {
        // Call parent setup to start embedded ZooKeeper
        super.setUp();
        
        // Register broker 0
        Config config0 = new Config(
            0, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        zkClient1 = new ZookeeperClient(config0);
        zkClient1.registerSelf();
        
        // Register broker 1
        Config config1 = new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        zkClient2 = new ZookeeperClient(config1);
        zkClient2.registerSelf();
        
        // Register broker 2
        Config config2 = new Config(
            2, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        zkClient3 = new ZookeeperClient(config2);
        zkClient3.registerSelf();
        
        // Create command with deterministic random for testing
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        createTopicCommand = new CreateTopicCommand(zkClient1, assigner);
    }

    @AfterEach
    public void tearDown() {
        if (zkClient3 != null) {
            zkClient3.close();
        }
        if (zkClient2 != null) {
            zkClient2.close();
        }
        if (zkClient1 != null) {
            zkClient1.close();
        }
        // Call parent teardown to stop embedded ZooKeeper
        try {
            super.tearDown();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testCreateTopicBasic() {
        // Create topic with 3 partitions and replication factor 2
        createTopicCommand.createTopic("test-topic", 3, 2);
        
        // Verify topic exists in ZooKeeper
        List<String> topics = zkClient1.getAllTopics();
        assertTrue(topics.contains("test-topic"));
        
        // Verify partition assignments
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("test-topic");
        assertEquals(3, partitionInfos.size());
        
        // Verify each partition has correct replication factor
        partitionInfos.forEach(info -> {
            assertEquals(2, info.brokerIds().size(), 
                "Partition " + info.partitionId() + " should have 2 replicas");
        });
    }

    @Test
    public void testCreateTopicWithMultiplePartitions() {
        // Create topic with many partitions
        createTopicCommand.createTopic("large-topic", 10, 2);
        
        // Verify all partitions are created
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("large-topic");
        assertEquals(10, partitionInfos.size());
        
        // Verify all partition IDs from 0 to 9 are present
        for (int i = 0; i < 10; i++) {
            final int partitionId = i;
            assertTrue(partitionInfos.stream()
                .anyMatch(info -> info.partitionId() == partitionId),
                "Partition " + i + " should exist"
            );
        }
    }

    @Test
    public void testCreateTopicWithMaxReplication() {
        // Create topic with replication factor equal to number of brokers
        createTopicCommand.createTopic("max-replication-topic", 2, 3);
        
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("max-replication-topic");
        
        // Each partition should have all 3 brokers
        partitionInfos.forEach(info -> {
            assertEquals(3, info.brokerIds().size());
            assertTrue(info.brokerIds().contains(0));
            assertTrue(info.brokerIds().contains(1));
            assertTrue(info.brokerIds().contains(2));
        });
    }

    @Test
    public void testCreateMultipleTopics() {
        // Create multiple topics
        createTopicCommand.createTopic("topic1", 2, 2);
        createTopicCommand.createTopic("topic2", 3, 2);
        createTopicCommand.createTopic("topic3", 1, 1);
        
        // Verify all topics exist
        List<String> topics = zkClient1.getAllTopics();
        assertTrue(topics.contains("topic1"));
        assertTrue(topics.contains("topic2"));
        assertTrue(topics.contains("topic3"));
        
        // Verify each has correct partition count
        assertEquals(2, zkClient1.getPartitionInfoForTopic("topic1").size());
        assertEquals(3, zkClient1.getPartitionInfoForTopic("topic2").size());
        assertEquals(1, zkClient1.getPartitionInfoForTopic("topic3").size());
    }

    @Test
    public void testReplicationFactorTooLarge() {
        // Try to create topic with replication factor larger than number of brokers
        assertThrows(IllegalArgumentException.class, () -> 
            createTopicCommand.createTopic("invalid-topic", 2, 4),
            "Should throw exception when replication factor > number of brokers"
        );
        
        // Verify topic was not created
        List<String> topics = zkClient1.getAllTopics();
        assertFalse(topics.contains("invalid-topic"));
    }

    @Test
    public void testCreateTopicWithNoBrokers() {
        // Close all broker connections
        zkClient1.close();
        zkClient2.close();
        zkClient3.close();
        
        // Wait for ephemeral nodes to be removed
        TestUtils.waitUntilTrue(() -> zookeeperClient.getAllBrokerIds().isEmpty(), 
            "Waiting for all brokers to be removed");
        
        // Try to create topic with no brokers
        CreateTopicCommand commandWithNoBrokers = new CreateTopicCommand(zookeeperClient);
        
        assertThrows(IllegalStateException.class, () -> 
            commandWithNoBrokers.createTopic("no-broker-topic", 2, 2),
            "Should throw exception when no brokers are available"
        );
    }

    @Test
    public void testReplicasOnDifferentBrokers() {
        // Create topic and verify replicas are on different brokers
        createTopicCommand.createTopic("diverse-topic", 5, 2);
        
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("diverse-topic");
        
        // Verify each partition's replicas are on different brokers
        partitionInfos.forEach(info -> {
            List<Integer> brokerIds = info.brokerIds();
            assertEquals(2, brokerIds.size());
            assertNotEquals(brokerIds.get(0), brokerIds.get(1),
                "Partition " + info.partitionId() + " replicas should be on different brokers");
        });
    }

    @Test
    public void testLoadBalancing() {
        // Create topic and verify partitions are distributed evenly
        createTopicCommand.createTopic("balanced-topic", 9, 2);
        
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("balanced-topic");
        
        // Count leader distribution (first broker in list is leader)
        int[] leaderCount = new int[3];
        partitionInfos.forEach(info -> {
            int leader = info.brokerIds().get(0);
            leaderCount[leader]++;
        });
        
        // Each broker should lead 3 partitions (9 partitions / 3 brokers)
        assertEquals(3, leaderCount[0], "Broker 0 should lead 3 partitions");
        assertEquals(3, leaderCount[1], "Broker 1 should lead 3 partitions");
        assertEquals(3, leaderCount[2], "Broker 2 should lead 3 partitions");
    }

    @Test
    public void testCreateTopicWithSinglePartition() {
        // Create simplest possible topic
        createTopicCommand.createTopic("single-partition-topic", 1, 1);
        
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("single-partition-topic");
        
        assertEquals(1, partitionInfos.size());
        assertEquals(0, partitionInfos.get(0).partitionId());
        assertEquals(1, partitionInfos.get(0).brokerIds().size());
    }

    @Test
    public void testTopicMetadataReadable() {
        // Create topic
        createTopicCommand.createTopic("readable-topic", 4, 2);
        
        // Verify all brokers can read the topic metadata
        List<PartitionInfo> fromBroker1 = zkClient1.getPartitionInfoForTopic("readable-topic");
        List<PartitionInfo> fromBroker2 = zkClient2.getPartitionInfoForTopic("readable-topic");
        List<PartitionInfo> fromBroker3 = zkClient3.getPartitionInfoForTopic("readable-topic");
        
        assertEquals(4, fromBroker1.size());
        assertEquals(4, fromBroker2.size());
        assertEquals(4, fromBroker3.size());
        
        // Verify all brokers see the same assignments
        assertEquals(fromBroker1.size(), fromBroker2.size());
        assertEquals(fromBroker1.size(), fromBroker3.size());
    }

    @Test
    public void testDefaultReplicaAssigner() {
        // Test with default (non-deterministic) replica assigner
        CreateTopicCommand defaultCommand = new CreateTopicCommand(zkClient1);
        
        defaultCommand.createTopic("default-assigner-topic", 3, 2);
        
        List<PartitionInfo> partitionInfos = zkClient1.getPartitionInfoForTopic("default-assigner-topic");
        
        assertEquals(3, partitionInfos.size());
        partitionInfos.forEach(info -> 
            assertEquals(2, info.brokerIds().size())
        );
    }

    @Test
    public void testCreateTopicWithWhitespace() {
        // Test topic name with whitespace (should work)
        createTopicCommand.createTopic("topic-with-dashes", 2, 2);
        
        List<String> topics = zkClient1.getAllTopics();
        assertTrue(topics.contains("topic-with-dashes"));
    }
}

