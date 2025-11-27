package com.workshop.common;

import com.workshop.zookeeper.PartitionInfo;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ReplicaAssigner.
 * 
 * Verifies that partition replica assignment:
 * - Distributes partitions evenly across brokers
 * - Places replicas on different brokers
 * - Handles edge cases correctly
 */
public class ReplicaAssignerTest {

    @Test
    public void testBasicAssignment() {
        // Test with 3 brokers, 6 partitions, replication factor 2
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42)); // Seeded for deterministic testing
        List<Integer> brokers = List.of(0, 1, 2);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 6, 2);
        
        // Verify correct number of partitions
        assertEquals(6, assignments.size());
        
        // Verify each partition has correct replication factor
        assignments.forEach(info -> {
            assertEquals(2, info.brokerIds().size(), 
                "Partition " + info.partitionId() + " should have 2 replicas");
        });
        
        // Verify all partition IDs are present
        Set<Integer> partitionIds = new HashSet<>();
        assignments.forEach(info -> partitionIds.add(info.partitionId()));
        assertEquals(Set.of(0, 1, 2, 3, 4, 5), partitionIds);
    }

    @Test
    public void testReplicasOnDifferentBrokers() {
        // Verify replicas are placed on different brokers
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        List<Integer> brokers = List.of(0, 1, 2, 3);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 4, 3);
        
        assignments.forEach(info -> {
            Set<Integer> uniqueBrokers = new HashSet<>(info.brokerIds());
            assertEquals(3, uniqueBrokers.size(), 
                "Partition " + info.partitionId() + " should have replicas on 3 different brokers");
        });
    }

    @Test
    public void testLoadBalancing() {
        // Verify partitions are distributed evenly
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        List<Integer> brokers = List.of(0, 1, 2);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 9, 2);
        
        // Count how many times each broker appears as leader (first in list)
        Map<Integer, Integer> leaderCount = new HashMap<>();
        assignments.forEach(info -> {
            int leader = info.brokerIds().get(0);
            leaderCount.put(leader, leaderCount.getOrDefault(leader, 0) + 1);
        });
        
        // Each broker should be leader for 3 partitions (9 partitions / 3 brokers)
        assertEquals(3, leaderCount.values().size(), "All brokers should be leaders");
        leaderCount.values().forEach(count -> 
            assertEquals(3, count, "Each broker should lead 3 partitions")
        );
    }

    @Test
    public void testSingleBrokerSinglePartition() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of(0);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 1, 1);
        
        assertEquals(1, assignments.size());
        PartitionInfo info = assignments.iterator().next();
        assertEquals(0, info.partitionId());
        assertEquals(List.of(0), info.brokerIds());
    }

    @Test
    public void testMaxReplicationFactor() {
        // Test with replication factor equal to number of brokers
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        List<Integer> brokers = List.of(0, 1, 2, 3);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 4, 4);
        
        assertEquals(4, assignments.size());
        
        // Each partition should have all 4 brokers as replicas
        assignments.forEach(info -> {
            assertEquals(4, info.brokerIds().size());
            Set<Integer> uniqueBrokers = new HashSet<>(info.brokerIds());
            assertEquals(4, uniqueBrokers.size(), "All brokers should be unique");
        });
    }

    @Test
    public void testManyPartitions() {
        // Test with many more partitions than brokers
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        List<Integer> brokers = List.of(0, 1, 2);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 100, 2);
        
        assertEquals(100, assignments.size());
        
        // Count leader distribution
        Map<Integer, Integer> leaderCount = new HashMap<>();
        assignments.forEach(info -> {
            int leader = info.brokerIds().get(0);
            leaderCount.put(leader, leaderCount.getOrDefault(leader, 0) + 1);
        });
        
        // Distribution should be roughly even (33-34 partitions per broker)
        leaderCount.values().forEach(count -> 
            assertTrue(count >= 33 && count <= 34, 
                "Leader count should be balanced: " + count)
        );
    }

    @Test
    public void testReplicationFactorTooLarge() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of(0, 1, 2);
        
        assertThrows(IllegalArgumentException.class, () -> 
            assigner.assignReplicasToBrokers(brokers, 3, 4),
            "Should throw exception when replication factor > number of brokers"
        );
    }

    @Test
    public void testEmptyBrokerList() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of();
        
        assertThrows(IllegalArgumentException.class, () -> 
            assigner.assignReplicasToBrokers(brokers, 3, 2),
            "Should throw exception for empty broker list"
        );
    }

    @Test
    public void testZeroPartitions() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of(0, 1, 2);
        
        assertThrows(IllegalArgumentException.class, () -> 
            assigner.assignReplicasToBrokers(brokers, 0, 2),
            "Should throw exception for zero partitions"
        );
    }

    @Test
    public void testZeroReplicationFactor() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of(0, 1, 2);
        
        assertThrows(IllegalArgumentException.class, () -> 
            assigner.assignReplicasToBrokers(brokers, 3, 0),
            "Should throw exception for zero replication factor"
        );
    }

    @Test
    public void testNegativePartitions() {
        ReplicaAssigner assigner = new ReplicaAssigner();
        List<Integer> brokers = List.of(0, 1, 2);
        
        assertThrows(IllegalArgumentException.class, () -> 
            assigner.assignReplicasToBrokers(brokers, -1, 2),
            "Should throw exception for negative partitions"
        );
    }

    @Test
    public void testDeterministicWithSeed() {
        // Test that same seed produces same assignments
        Random random1 = new Random(12345);
        Random random2 = new Random(12345);
        
        ReplicaAssigner assigner1 = new ReplicaAssigner(random1);
        ReplicaAssigner assigner2 = new ReplicaAssigner(random2);
        
        List<Integer> brokers = List.of(0, 1, 2, 3);
        
        Set<PartitionInfo> assignments1 = assigner1.assignReplicasToBrokers(brokers, 10, 3);
        Set<PartitionInfo> assignments2 = assigner2.assignReplicasToBrokers(brokers, 10, 3);
        
        // Convert to sorted lists for comparison
        List<PartitionInfo> list1 = new ArrayList<>(assignments1);
        List<PartitionInfo> list2 = new ArrayList<>(assignments2);
        list1.sort(Comparator.comparingInt(PartitionInfo::partitionId));
        list2.sort(Comparator.comparingInt(PartitionInfo::partitionId));
        
        assertEquals(list1.size(), list2.size());
        for (int i = 0; i < list1.size(); i++) {
            assertEquals(list1.get(i).partitionId(), list2.get(i).partitionId());
            assertEquals(list1.get(i).brokerIds(), list2.get(i).brokerIds());
        }
    }

    @Test
    public void testNonConsecutiveBrokerIds() {
        // Test with non-consecutive broker IDs (e.g., 10, 20, 30)
        ReplicaAssigner assigner = new ReplicaAssigner(new Random(42));
        List<Integer> brokers = List.of(10, 20, 30);
        
        Set<PartitionInfo> assignments = assigner.assignReplicasToBrokers(brokers, 6, 2);
        
        assertEquals(6, assignments.size());
        
        // Verify only valid broker IDs are used
        assignments.forEach(info -> {
            info.brokerIds().forEach(brokerId -> 
                assertTrue(brokers.contains(brokerId), 
                    "Broker ID " + brokerId + " should be in valid broker list")
            );
        });
    }
}

