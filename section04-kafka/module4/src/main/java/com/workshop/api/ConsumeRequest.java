package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.workshop.common.TopicAndPartition;

/**
 * Request to consume (read) messages from a partition starting at an offset.
 * 
 * Module 4: Added replicaId to track follower progress for high watermark updates.
 */
public class ConsumeRequest {
    private final TopicAndPartition topicAndPartition;
    private final String fetchIsolation;
    private final long offset;
    private final int replicaId;  // -1 for regular consumers, broker ID for follower fetchers

    @JsonCreator
    public ConsumeRequest(
            @JsonProperty("topicAndPartition") TopicAndPartition topicAndPartition,
            @JsonProperty("fetchIsolation") String fetchIsolation,
            @JsonProperty("offset") long offset,
            @JsonProperty("replicaId") int replicaId) {
        this.topicAndPartition = topicAndPartition;
        this.fetchIsolation = fetchIsolation;
        this.offset = offset;
        this.replicaId = replicaId;
    }

    // Backward compatibility constructor for tests
    public ConsumeRequest(TopicAndPartition topicAndPartition, long offset) {
        this(topicAndPartition, FetchIsolation.FetchLogEnd.toString(), offset, -1);
    }

    public TopicAndPartition getTopicAndPartition() {
        return topicAndPartition;
    }

    public String getFetchIsolation() {
        return fetchIsolation;
    }

    public long getOffset() {
        return offset;
    }

    public int getReplicaId() {
        return replicaId;
    }
}

