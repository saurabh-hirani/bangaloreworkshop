package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.workshop.common.TopicAndPartition;

/**
 * Request to consume (read) messages from a partition starting at an offset.
 */
public class ConsumeRequest {
    private final TopicAndPartition topicAndPartition;
    private final long offset;

    @JsonCreator
    public ConsumeRequest(
            @JsonProperty("topicAndPartition") TopicAndPartition topicAndPartition,
            @JsonProperty("offset") long offset) {
        this.topicAndPartition = topicAndPartition;
        this.offset = offset;
    }

    public TopicAndPartition getTopicAndPartition() {
        return topicAndPartition;
    }

    public long getOffset() {
        return offset;
    }
}

