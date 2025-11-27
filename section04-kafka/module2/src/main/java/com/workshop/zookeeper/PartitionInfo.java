package com.workshop.zookeeper;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Represents partition assignment information for a topic.
 * Stores which partition ID maps to which broker IDs (for replication).
 * 
 * In Module 2, this is a skeleton for the workshop assignment.
 * Students will implement storing this information in ZooKeeper at:
 * /brokers/topics/{topicName}
 */
public class PartitionInfo {
    private final int partitionId;
    private final List<Integer> brokerIds;

    public PartitionInfo(int partitionId, List<Integer> brokerIds) {
        this.partitionId = partitionId;
        this.brokerIds = brokerIds;
    }

    // Default constructor for Jackson deserialization
    private PartitionInfo() {
        this(0, Collections.emptyList());
    }

    public int partitionId() {
        return partitionId;
    }

    public List<Integer> brokerIds() {
        return brokerIds;
    }

    public int getPartitionId() {
        return partitionId;
    }

    public List<Integer> getBrokerIds() {
        return brokerIds;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        PartitionInfo that = (PartitionInfo) obj;
        return this.partitionId == that.partitionId &&
                Objects.equals(this.brokerIds, that.brokerIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partitionId, brokerIds);
    }

    @Override
    public String toString() {
        return "PartitionInfo[" +
                "partitionId=" + partitionId + ", " +
                "brokerIds=" + brokerIds + ']';
    }
}

