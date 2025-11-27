package com.workshop.common;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/**
 * Represents a unique identifier for a partition within a topic.
 * Topics are divided into partitions for scalability and parallelism.
 */
public record TopicAndPartition(String topic, int partition) {
    @JsonCreator
    public TopicAndPartition(@JsonProperty("topic") String topic,
                             @JsonProperty("partition") int partition) {
        if (topic == null || topic.isEmpty()) {
            throw new IllegalArgumentException("Topic cannot be null or empty");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("Partition must be non-negative");
        }
        this.topic = topic;
        this.partition = partition;
    }

    @Override
    public String toString() {
        return "[" + topic + "," + partition + "]";
    }
}

