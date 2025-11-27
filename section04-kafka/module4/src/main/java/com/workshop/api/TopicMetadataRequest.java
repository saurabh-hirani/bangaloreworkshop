package com.workshop.api;

/**
 * Request from client to broker to fetch metadata about a topic.
 * 
 * This is used by producers and consumers to discover:
 * - How many partitions a topic has
 * - Which broker is the leader for each partition
 * - Where to send produce/fetch requests
 * 
 * Workflow:
 * 1. Client connects to any broker (bootstrap broker)
 * 2. Client sends TopicMetadataRequest for a topic
 * 3. Broker responds with partition count and leader info
 * 4. Client caches this metadata
 * 5. Client sends produce/fetch requests directly to partition leaders
 */
public class TopicMetadataRequest {
    private String topicName;

    // Constructor for client code
    public TopicMetadataRequest(String topicName) {
        this.topicName = topicName;
    }

    // Default constructor for Jackson
    private TopicMetadataRequest() {
    }

    public String getTopicName() {
        return topicName;
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
    }
}

