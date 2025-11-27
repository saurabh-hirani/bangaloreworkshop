package com.workshop.common;

import com.workshop.zookeeper.PartitionInfo;

import java.util.*;
import java.util.stream.Collectors;

/**
 * Assigns partition replicas to brokers in a distributed manner.
 * 
 * This class implements Kafka's partition assignment algorithm which:
 * 1. Distributes partitions evenly across brokers
 * 2. Spreads replicas to avoid concentration on single brokers
 * 3. Uses randomization to avoid hotspots
 * 
 * The algorithm ensures:
 * - Leaders are evenly distributed
 * - Replicas are placed on different brokers than the leader
 * - Load is balanced across the cluster
 * 
 * Reference implementation: distrib-broker-java ReplicaAssigner
 */
public class ReplicaAssigner {
    private final Random random;

    /**
     * Creates a ReplicaAssigner with a specific random generator.
     * Useful for testing with a seeded random.
     * 
     * @param random Random number generator for deterministic assignment
     */
    public ReplicaAssigner(Random random) {
        this.random = random;
    }

    /**
     * Creates a ReplicaAssigner with default random generator.
     */
    public ReplicaAssigner() {
        this(new Random());
    }

    /**
     * Assigns replicas for partitions across available brokers.
     * 
     * Algorithm:
     * 1. Start at a random broker (to avoid always starting at broker 0)
     * 2. For each partition, assign leader to next broker in round-robin
     * 3. For replicas, shift by a random offset to spread them out
     * 4. Wrap around when reaching end of broker list
     * 
     * Example with 3 brokers, 6 partitions, replication factor 2:
     * - P0: [B0, B1]
     * - P1: [B1, B2]
     * - P2: [B2, B0]
     * - P3: [B0, B1]
     * - P4: [B1, B2]
     * - P5: [B2, B0]
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * public Set<PartitionReplicas> assignReplicasToBrokers(List<Integer> brokerList, 
     *                                                        int nPartitions, 
     *                                                        int replicationFactor) {
     *     Map<Integer, List<Integer>> ret = new HashMap<>();
     *     int startIndex = random.nextInt(brokerList.size());
     *     int currentPartitionId = 0;
     *     int nextReplicaShift = random.nextInt(brokerList.size());
     * 
     *     for (int partitionId = 0; partitionId < nPartitions; partitionId++) {
     *         if (currentPartitionId > 0 && (currentPartitionId % brokerList.size() == 0)) {
     *             nextReplicaShift++;
     *         }
     *         int firstReplicaIndex = (currentPartitionId + startIndex) % brokerList.size();
     *         List<Integer> replicaList = new ArrayList<>();
     *         replicaList.add(brokerList.get(firstReplicaIndex));
     * 
     *         for (int j = 0; j < replicationFactor - 1; j++) {
     *             int index = getWrappedIndex(firstReplicaIndex, nextReplicaShift, j, brokerList.size());
     *             replicaList.add(brokerList.get(index));
     *         }
     *         ret.put(currentPartitionId, replicaList);
     *         currentPartitionId++;
     *     }
     * 
     *     return ret.keySet().stream()
     *             .map(id -> new PartitionReplicas(id, ret.get(id)))
     *             .collect(Collectors.toSet());
     * }
     * 
     * @param brokerList List of available broker IDs
     * @param nPartitions Number of partitions to create
     * @param replicationFactor Number of replicas per partition
     * @return Set of partition assignments (partition ID -> list of broker IDs)
     */
    public Set<PartitionInfo> assignReplicasToBrokers(List<Integer> brokerList, 
                                                       int nPartitions, 
                                                       int replicationFactor) {
        if (brokerList.isEmpty()) {
            throw new IllegalArgumentException("Broker list cannot be empty");
        }
        if (replicationFactor > brokerList.size()) {
            throw new IllegalArgumentException(
                "Replication factor (" + replicationFactor + ") cannot be larger than " +
                "number of brokers (" + brokerList.size() + ")"
            );
        }
        if (nPartitions <= 0) {
            throw new IllegalArgumentException("Number of partitions must be positive");
        }
        if (replicationFactor <= 0) {
            throw new IllegalArgumentException("Replication factor must be positive");
        }

        Map<Integer, List<Integer>> ret = new HashMap<>();
        int startIndex = random.nextInt(brokerList.size());
        int currentPartitionId = 0;
        int nextReplicaShift = random.nextInt(brokerList.size());

        for (int partitionId = 0; partitionId < nPartitions; partitionId++) {
            // Adjust replica shift after cycling through all brokers
            if (currentPartitionId > 0 && (currentPartitionId % brokerList.size() == 0)) {
                nextReplicaShift++;
            }
            
            // Select first replica (leader) in round-robin fashion
            int firstReplicaIndex = (currentPartitionId + startIndex) % brokerList.size();
            List<Integer> replicaList = new ArrayList<>();
            replicaList.add(brokerList.get(firstReplicaIndex));

            // Select remaining replicas with shifting to spread them out
            for (int j = 0; j < replicationFactor - 1; j++) {
                int index = getWrappedIndex(firstReplicaIndex, nextReplicaShift, j, brokerList.size());
                replicaList.add(brokerList.get(index));
            }
            
            ret.put(currentPartitionId, replicaList);
            currentPartitionId++;
        }

        // Convert to PartitionInfo objects
        return ret.keySet().stream()
                .map(id -> new PartitionInfo(id, ret.get(id)))
                .collect(Collectors.toSet());
    }

    /**
     * Calculates wrapped index for replica placement.
     * 
     * This ensures replicas are placed on different brokers than the leader,
     * with shifting to avoid patterns that would create hotspots.
     * 
     * Reference implementation from distrib-broker-java:
     * 
     * private int getWrappedIndex(int firstReplicaIndex, int secondReplicaShift, 
     *                             int replicaIndex, int nBrokers) {
     *     int shift = 1 + (secondReplicaShift + replicaIndex) % (nBrokers - 1);
     *     return (firstReplicaIndex + shift) % nBrokers;
     * }
     * 
     * @param firstReplicaIndex Index of the first replica (leader)
     * @param secondReplicaShift Random shift value
     * @param replicaIndex Index of current replica being assigned
     * @param nBrokers Total number of brokers
     * @return Wrapped index for broker assignment
     */
    private int getWrappedIndex(int firstReplicaIndex, int secondReplicaShift, 
                                int replicaIndex, int nBrokers) {
        int shift = 1 + (secondReplicaShift + replicaIndex) % (nBrokers - 1);
        return (firstReplicaIndex + shift) % nBrokers;
    }
}

