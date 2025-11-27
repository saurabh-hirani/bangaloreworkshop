package com.workshop.api;

import com.workshop.cluster.PartitionStateInfo;
import com.workshop.common.TopicAndPartition;

import java.util.HashMap;
import java.util.Map;

/**
 * Response containing metadata about a topic's partitions.
 * 
 * Contains a map of:
 * - TopicAndPartition (topic name + partition ID) → PartitionStateInfo (leader + replicas)
 * 
 * This allows clients to:
 * - Discover how many partitions exist
 * - Find out who is the leader for each partition
 * - Determine which broker to send requests to
 * 
 * Example response for topic "orders" with 3 partitions:
 * {
 *   TopicAndPartition("orders", 0) → PartitionStateInfo(leader=1, replicas=[1,2,3])
 *   TopicAndPartition("orders", 1) → PartitionStateInfo(leader=2, replicas=[2,3,1])
 *   TopicAndPartition("orders", 2) → PartitionStateInfo(leader=3, replicas=[3,1,2])
 * }
 */
public class TopicMetadataResponse {
    private Map<TopicAndPartition, PartitionStateInfo> topicPartitions;

    // Constructor for broker code
    public TopicMetadataResponse(Map<TopicAndPartition, PartitionStateInfo> topicPartitions) {
        this.topicPartitions = topicPartitions;
    }

    // Default constructor for Jackson
    private TopicMetadataResponse() {
        this.topicPartitions = new HashMap<>();
    }

    public Map<TopicAndPartition, PartitionStateInfo> getTopicPartitions() {
        return topicPartitions;
    }

    public void setTopicPartitions(Map<TopicAndPartition, PartitionStateInfo> topicPartitions) {
        this.topicPartitions = topicPartitions;
    }
}

