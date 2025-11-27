package com.workshop.api;

import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.log.Log;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.partition.Partition;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * API handler for processing client requests.
 * This class handles produce and fetch requests by delegating to the appropriate partitions.
 */
public class SimpleKafkaApi {
    // In-memory registry of all partitions
    private final Map<TopicAndPartition, Partition> allPartitions = new ConcurrentHashMap<>();

    /**
     * Handles an incoming request and returns the response.
     * 
     * @param request The incoming request
     * @return The response
     */
    public RequestOrResponse handle(RequestOrResponse request) {
        switch (request.getRequestId()) {
            case RequestKeys.ProduceKey:
                return handleProduce(request);
            case RequestKeys.FetchKey:
                return handleFetch(request);
            default:
                throw new IllegalArgumentException("Unknown request ID: " + request.getRequestId());
        }
    }

    /**
     * Handles a produce request by appending the message to the partition.
     */
    private RequestOrResponse handleProduce(RequestOrResponse request) {
        ProduceRequest produceRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(), 
            ProduceRequest.class
        );

        // Get or create partition
        Partition partition = getOrCreatePartition(produceRequest.getTopicAndPartition());

        // Append message and get offset
        Message msg = produceRequest.getMessage();
        long offset = partition.append(msg.getKey(), msg.getValue());

        // Return response with offset
        ProduceResponse response = new ProduceResponse(offset);
        return new RequestOrResponse(
            RequestKeys.ProduceKey,
            JsonSerDes.serialize(response),
            request.getCorrelationId()
        );
    }

    /**
     * Handles a fetch request by reading messages from the partition.
     */
    private RequestOrResponse handleFetch(RequestOrResponse request) {
        ConsumeRequest consumeRequest = JsonSerDes.deserialize(
            request.getMessageBodyJson(),
            ConsumeRequest.class
        );

        // Get or create partition
        Partition partition = getOrCreatePartition(consumeRequest.getTopicAndPartition());

        // Read messages starting from the requested offset
        List<Log.Message> messages = partition.read(consumeRequest.getOffset(), -1);

        // Convert to DTO list
        List<Message> dtoList = new ArrayList<>(messages.size());
        for (Log.Message m : messages) {
            dtoList.add(new Message(m.key, m.value));
        }

        // Return response with messages
        ConsumeResponse response = new ConsumeResponse(dtoList);
        return new RequestOrResponse(
            RequestKeys.FetchKey,
            JsonSerDes.serialize(response),
            request.getCorrelationId()
        );
    }

    /**
     * Gets an existing partition or creates a new one if it doesn't exist.
     */
    private Partition getOrCreatePartition(TopicAndPartition topicAndPartition) {
        return allPartitions.computeIfAbsent(topicAndPartition, tp -> {
            try {
                // For Module 2, we need Config - we'll handle this in Broker
                throw new UnsupportedOperationException(
                    "Partition must be registered before use. Call registerPartition() first."
                );
            } catch (Exception e) {
                throw new RuntimeException("Failed to create partition " + topicAndPartition, e);
            }
        });
    }

    /**
     * Registers a partition with the API handler.
     * This should be called during broker initialization.
     */
    public void registerPartition(Partition partition) {
        allPartitions.put(partition.getTopicAndPartition(), partition);
    }

    /**
     * Returns all registered partitions.
     */
    public Map<TopicAndPartition, Partition> getAllPartitions() {
        return new ConcurrentHashMap<>(allPartitions);
    }
}

