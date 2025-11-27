package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.workshop.common.TopicAndPartition;

/**
 * Request to produce (append) a message to a partition.
 */
public class ProduceRequest {
    private final TopicAndPartition topicAndPartition;
    private final Message message;

    @JsonCreator
    public ProduceRequest(
            @JsonProperty("topicAndPartition") TopicAndPartition topicAndPartition,
            @JsonProperty("message") Message message) {
        this.topicAndPartition = topicAndPartition;
        this.message = message;
    }

    public TopicAndPartition getTopicAndPartition() {
        return topicAndPartition;
    }

    public Message getMessage() {
        return message;
    }
}

