package com.workshop.cluster;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.common.Config;
import com.workshop.common.TopicAndPartition;
import com.workshop.partition.Partition;
import com.workshop.zookeeper.BrokerMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for LeaderAndIsr request handling.
 * 
 * This test verifies that:
 * - Brokers correctly handle LeaderAndIsr requests
 * - Partitions are created as leaders or followers based on assignments
 * - ReplicaManager correctly manages partition state
 * 
 * These are unit tests that don't require ZooKeeper.
 */
public class LeaderAndIsrTest {
    private Config config;
    private ReplicaManager replicaManager;
    private SimpleKafkaApi kafkaApi;
    private Path tempLogDir;

    @BeforeEach
    public void setUp() throws IOException {
        // Create temporary log directory
        tempLogDir = Files.createTempDirectory("test-log-");
        
        // Create configuration
        config = new Config(
                1,                              // brokerId
                "localhost",                     // hostname
                9092,                            // port
                "localhost:2181",                // zkConnect
                List.of(tempLogDir.toString())   // logDirs
        );

        // Create ReplicaManager and API
        replicaManager = new ReplicaManager(config);
        kafkaApi = new SimpleKafkaApi(config, replicaManager);
    }

    @AfterEach
    public void tearDown() throws IOException {
        // Clean up temp directory
        if (tempLogDir != null && Files.exists(tempLogDir)) {
            Files.walk(tempLogDir)
                    .sorted((a, b) -> -a.compareTo(b))
                    .forEach(path -> {
                        try {
                            Files.delete(path);
                        } catch (IOException e) {
                            // Ignore
                        }
                    });
        }
    }

    @Test
    public void testMakePartitionLeader() {
        // Given: A topic and partition
        String topicName = "test-topic";
        int partitionId = 0;
        TopicAndPartition topicAndPartition = new TopicAndPartition(topicName, partitionId);

        // And: Replica assignments with broker 1 as leader
        BrokerMetadata broker1 = new BrokerMetadata(1, "localhost", 9092);
        BrokerMetadata broker2 = new BrokerMetadata(2, "localhost", 9093);
        BrokerMetadata broker3 = new BrokerMetadata(3, "localhost", 9094);
        
        List<BrokerMetadata> replicas = Arrays.asList(broker1, broker2, broker3);
        PartitionStateInfo stateInfo = new PartitionStateInfo(1, replicas);

        // When: Making this broker (broker 1) a leader
        replicaManager.makeLeader(topicAndPartition, stateInfo);

        // Then: Partition should be created and marked as leader
        Partition partition = replicaManager.getPartition(topicAndPartition);
        assertNotNull(partition, "Partition should be created");
        assertTrue(partition.isLeader(), "Partition should be marked as leader");
        assertEquals(broker1.id(), partition.getLeaderBroker().id(), "Leader broker should be broker 1");
    }

    @Test
    public void testMakePartitionFollower() {
        // Given: A topic and partition
        String topicName = "test-topic";
        int partitionId = 0;
        TopicAndPartition topicAndPartition = new TopicAndPartition(topicName, partitionId);

        // And: A leader broker (not this broker)
        BrokerMetadata leader = new BrokerMetadata(2, "localhost", 9093);

        // When: Making this broker a follower
        replicaManager.makeFollower(topicAndPartition, leader);

        // Then: Partition should be created and marked as follower
        Partition partition = replicaManager.getPartition(topicAndPartition);
        assertNotNull(partition, "Partition should be created");
        assertFalse(partition.isLeader(), "Partition should not be marked as leader");
        assertEquals(leader.id(), partition.getLeaderBroker().id(), "Leader broker should be broker 2");
    }

    @Test
    public void testHandleLeaderAndIsrRequest() {
        // Given: Multiple partitions with different leadership assignments
        TopicAndPartition partition0 = new TopicAndPartition("orders", 0);
        TopicAndPartition partition1 = new TopicAndPartition("orders", 1);

        BrokerMetadata broker1 = new BrokerMetadata(1, "localhost", 9092);
        BrokerMetadata broker2 = new BrokerMetadata(2, "localhost", 9093);

        // Partition 0: broker 1 is leader (this broker)
        PartitionStateInfo state0 = new PartitionStateInfo(1, Arrays.asList(broker1, broker2));
        LeaderAndReplicas lr0 = new LeaderAndReplicas(partition0, state0);

        // Partition 1: broker 2 is leader (not this broker)
        PartitionStateInfo state1 = new PartitionStateInfo(2, Arrays.asList(broker2, broker1));
        LeaderAndReplicas lr1 = new LeaderAndReplicas(partition1, state1);

        List<LeaderAndReplicas> assignments = Arrays.asList(lr0, lr1);

        // When: Handling LeaderAndIsr request
        kafkaApi.handleLeaderAndReplicas(assignments);

        // Then: Partition 0 should be a leader
        Partition p0 = replicaManager.getPartition(partition0);
        assertNotNull(p0, "Partition 0 should be created");
        assertTrue(p0.isLeader(), "Partition 0 should be a leader");

        // And: Partition 1 should be a follower
        Partition p1 = replicaManager.getPartition(partition1);
        assertNotNull(p1, "Partition 1 should be created");
        assertFalse(p1.isLeader(), "Partition 1 should be a follower");
    }

    @Test
    public void testMultipleTopicsAndPartitions() {
        // Given: Multiple topics with multiple partitions
        BrokerMetadata broker1 = new BrokerMetadata(1, "localhost", 9092);
        BrokerMetadata broker2 = new BrokerMetadata(2, "localhost", 9093);
        BrokerMetadata broker3 = new BrokerMetadata(3, "localhost", 9094);

        List<BrokerMetadata> replicas = Arrays.asList(broker1, broker2, broker3);

        // Topic: orders, 3 partitions (broker 1 leads all)
        LeaderAndReplicas orders0 = new LeaderAndReplicas(
                new TopicAndPartition("orders", 0),
                new PartitionStateInfo(1, replicas)
        );
        LeaderAndReplicas orders1 = new LeaderAndReplicas(
                new TopicAndPartition("orders", 1),
                new PartitionStateInfo(1, replicas)
        );
        LeaderAndReplicas orders2 = new LeaderAndReplicas(
                new TopicAndPartition("orders", 2),
                new PartitionStateInfo(1, replicas)
        );

        // Topic: users, 2 partitions (broker 1 follows all)
        LeaderAndReplicas users0 = new LeaderAndReplicas(
                new TopicAndPartition("users", 0),
                new PartitionStateInfo(2, replicas)
        );
        LeaderAndReplicas users1 = new LeaderAndReplicas(
                new TopicAndPartition("users", 1),
                new PartitionStateInfo(3, replicas)
        );

        List<LeaderAndReplicas> assignments = Arrays.asList(
                orders0, orders1, orders2, users0, users1
        );

        // When: Handling all assignments
        kafkaApi.handleLeaderAndReplicas(assignments);

        // Then: All partitions should be created
        assertEquals(5, replicaManager.getAllPartitions().size(), "Should have 5 partitions");

        // And: Orders partitions should be leaders
        assertTrue(replicaManager.getPartition(new TopicAndPartition("orders", 0)).isLeader());
        assertTrue(replicaManager.getPartition(new TopicAndPartition("orders", 1)).isLeader());
        assertTrue(replicaManager.getPartition(new TopicAndPartition("orders", 2)).isLeader());

        // And: Users partitions should be followers
        assertFalse(replicaManager.getPartition(new TopicAndPartition("users", 0)).isLeader());
        assertFalse(replicaManager.getPartition(new TopicAndPartition("users", 1)).isLeader());
    }

    @Test
    public void testHighWatermarkInitialization() {
        // Given: A partition with 3 replicas
        TopicAndPartition topicAndPartition = new TopicAndPartition("test", 0);
        
        BrokerMetadata broker1 = new BrokerMetadata(1, "localhost", 9092);
        BrokerMetadata broker2 = new BrokerMetadata(2, "localhost", 9093);
        BrokerMetadata broker3 = new BrokerMetadata(3, "localhost", 9094);
        
        List<BrokerMetadata> replicas = Arrays.asList(broker1, broker2, broker3);
        PartitionStateInfo stateInfo = new PartitionStateInfo(1, replicas);

        // When: Making this broker a leader
        replicaManager.makeLeader(topicAndPartition, stateInfo);

        // Then: High watermark should be initialized to 0
        Partition partition = replicaManager.getPartition(topicAndPartition);
        assertEquals(0L, partition.highWatermark(), "High watermark should start at 0");
    }

    @Test
    public void testReplicaOffsetTracking() {
        // Given: A partition as leader
        TopicAndPartition topicAndPartition = new TopicAndPartition("test", 0);
        
        BrokerMetadata broker1 = new BrokerMetadata(1, "localhost", 9092);
        BrokerMetadata broker2 = new BrokerMetadata(2, "localhost", 9093);
        
        List<BrokerMetadata> replicas = Arrays.asList(broker1, broker2);
        PartitionStateInfo stateInfo = new PartitionStateInfo(1, replicas);

        replicaManager.makeLeader(topicAndPartition, stateInfo);
        Partition partition = replicaManager.getPartition(topicAndPartition);

        // When: Updating replica offsets
        partition.updateReplicaOffset(1, 10);  // Leader at offset 10
        partition.updateReplicaOffset(2, 8);   // Follower at offset 8

        // Then: High watermark should be minimum (8)
        assertEquals(8L, partition.highWatermark(), 
                    "High watermark should be minimum of all replica offsets");

        // When: Follower catches up
        partition.updateReplicaOffset(2, 10);  // Follower catches up

        // Then: High watermark should increase to 10
        assertEquals(10L, partition.highWatermark(), 
                    "High watermark should increase when all replicas catch up");
    }
}

