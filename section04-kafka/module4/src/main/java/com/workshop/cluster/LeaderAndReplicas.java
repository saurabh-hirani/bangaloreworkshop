package com.workshop.cluster;

import com.workshop.common.TopicAndPartition;

import java.util.Objects;

/**
 * Combines a partition identifier with its state information.
 * 
 * This is the core data structure sent by the controller to brokers
 * to communicate partition leadership assignments.
 * 
 * When a broker receives this:
 * - If it's the leader → it starts accepting writes
 * - If it's a follower → it starts replicating from the leader
 * 
 * Reference implementation: distrib-broker-java LeaderAndReplicas
 */
public final class LeaderAndReplicas {
    private final TopicAndPartition topicPartition;
    private final PartitionStateInfo partitionStateInfo;

    /**
     * Creates leadership information for a partition.
     * 
     * @param topicPartition The topic and partition this applies to
     * @param partitionStateInfo The leadership and replica information
     */
    public LeaderAndReplicas(TopicAndPartition topicPartition,
                             PartitionStateInfo partitionStateInfo) {
        this.topicPartition = topicPartition;
        this.partitionStateInfo = partitionStateInfo;
    }

    // Default constructor for Jackson deserialization
    private LeaderAndReplicas() {
        this(null, null);
    }

    /**
     * @return The topic and partition this leadership info applies to
     */
    public TopicAndPartition topicPartition() {
        return topicPartition;
    }

    /**
     * @return The partition state including leader and replicas
     */
    public PartitionStateInfo partitionStateInfo() {
        return partitionStateInfo;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        var that = (LeaderAndReplicas) obj;
        return Objects.equals(this.topicPartition, that.topicPartition) &&
                Objects.equals(this.partitionStateInfo, that.partitionStateInfo);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topicPartition, partitionStateInfo);
    }

    @Override
    public String toString() {
        return "LeaderAndReplicas[" +
                "topicPartition=" + topicPartition + ", " +
                "partitionStateInfo=" + partitionStateInfo + ']';
    }
}

