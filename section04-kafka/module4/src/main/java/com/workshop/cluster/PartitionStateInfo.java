package com.workshop.cluster;

import com.workshop.zookeeper.BrokerMetadata;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Represents the state of a partition including its leader and replicas.
 * 
 * This is sent by the controller to brokers via LeaderAndIsrRequest to inform
 * them about partition leadership changes.
 * 
 * In Kafka's architecture:
 * - One broker is elected as the leader for a partition
 * - Other brokers in the replica list are followers
 * - The leader handles all reads and writes
 * - Followers replicate data from the leader
 * 
 * Reference implementation: distrib-broker-java PartitionInfo
 */
public final class PartitionStateInfo {
    private final int leaderBrokerId;
    private final List<BrokerMetadata> allReplicas;

    /**
     * Creates partition state information.
     * 
     * @param leaderBrokerId ID of the broker that is the leader for this partition
     * @param allReplicas List of all replicas (including leader) for this partition
     */
    public PartitionStateInfo(int leaderBrokerId, List<BrokerMetadata> allReplicas) {
        this.leaderBrokerId = leaderBrokerId;
        this.allReplicas = allReplicas;
    }

    // Default constructor for Jackson deserialization
    private PartitionStateInfo() {
        this(-1, Collections.emptyList());
    }

    /**
     * @return The broker ID of the partition leader
     */
    public int leaderBrokerId() {
        return leaderBrokerId;
    }

    /**
     * @return The leader broker metadata
     */
    public BrokerMetadata getLeaderBroker() {
        return allReplicas.stream()
                .filter(b -> b.id() == leaderBrokerId)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException(
                    "Leader broker " + leaderBrokerId + " not found in replica list"
                ));
    }

    /**
     * @return List of all replica brokers (including leader)
     */
    public List<BrokerMetadata> allBrokers() {
        return allReplicas;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        var that = (PartitionStateInfo) obj;
        return this.leaderBrokerId == that.leaderBrokerId &&
                Objects.equals(this.allReplicas, that.allReplicas);
    }

    @Override
    public int hashCode() {
        return Objects.hash(leaderBrokerId, allReplicas);
    }

    @Override
    public String toString() {
        return "PartitionStateInfo[" +
                "leaderBrokerId=" + leaderBrokerId + ", " +
                "allReplicas=" + allReplicas + ']';
    }
}

