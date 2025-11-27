package com.workshop.client;

import com.workshop.api.*;
import com.workshop.cluster.PartitionStateInfo;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.network.SocketClient;
import com.workshop.zookeeper.BrokerMetadata;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Simple consumer client for reading messages from Kafka-like broker.
 * 
 * Workflow:
 * 1. Consumer connects to bootstrap broker
 * 2. Fetches topic metadata (partition count, leaders)
 * 3. For each partition, sends fetch request to the leader
 * 4. Aggregates messages from all partitions
 * 5. Returns all messages as a map
 * 
 * Example usage:
 * <pre>
 * InetAddressAndPort bootstrap = InetAddressAndPort.create("localhost", 9092);
 * SimpleConsumer consumer = new SimpleConsumer(bootstrap);
 * Map<String, String> messages = consumer.consume("orders", FetchIsolation.FetchLogEnd);
 * messages.forEach((key, value) -> System.out.println(key + " = " + value));
 * </pre>
 */
public class SimpleConsumer {
    private static final Logger logger = Logger.getLogger(SimpleConsumer.class.getName());

    private final InetAddressAndPort bootstrapBroker;
    private final SocketClient socketClient;
    private final AtomicInteger correlationId = new AtomicInteger(0);

    /**
     * Creates a consumer with the given bootstrap broker.
     * 
     * @param bootstrapBroker Any broker in the cluster (used to fetch metadata)
     */
    public SimpleConsumer(InetAddressAndPort bootstrapBroker) {
        this(bootstrapBroker, new SocketClient());
    }

    /**
     * Creates a consumer with custom socket client (useful for testing).
     * 
     * @param bootstrapBroker Bootstrap broker address
     * @param socketClient Custom socket client
     */
    public SimpleConsumer(InetAddressAndPort bootstrapBroker, SocketClient socketClient) {
        this.bootstrapBroker = bootstrapBroker;
        this.socketClient = socketClient;
    }

    /**
     * Consumes all messages from all partitions of a topic.
     * 
     * Steps:
     * 1. Fetch topic metadata (which partitions exist, who are the leaders)
     * 2. For each partition, fetch messages from the leader
     * 3. Aggregate all messages into a single map
     * 4. Return the complete message map
     * 
     * @param topic The topic name
     * @param fetchIsolation Determines which messages to read (e.g., only committed)
     * @return Map of message key to message value
     * @throws IOException if communication fails
     */
    public Map<String, String> consume(String topic, FetchIsolation fetchIsolation) throws IOException {
        Map<String, String> result = new HashMap<>();
        
        // Step 1: Fetch topic metadata
        Map<TopicAndPartition, PartitionStateInfo> topicMetadata = fetchTopicMetadata(topic);
        
        if (topicMetadata.isEmpty()) {
            logger.warning("Topic " + topic + " not found or has no partitions");
            return result;
        }
        
        logger.info("Consuming from topic=" + topic + ", partitions=" + topicMetadata.size() + 
                   ", isolation=" + fetchIsolation);
        
        // Step 2 & 3: Fetch messages from each partition and aggregate
        for (Map.Entry<TopicAndPartition, PartitionStateInfo> entry : topicMetadata.entrySet()) {
            TopicAndPartition topicPartition = entry.getKey();
            PartitionStateInfo partitionInfo = entry.getValue();
            BrokerMetadata leader = partitionInfo.getLeaderBroker();
            
            logger.info("Fetching from partition=" + topicPartition.partition() + 
                       ", leader=broker" + leader.id());
            
            // Create fetch request
            ConsumeRequest consumeRequest = new ConsumeRequest(
                    topicPartition,
                    fetchIsolation.toString(),
                    1,  // Start from offset 1 (skip offset 0)
                    -1  // -1 for regular consumers (not replica fetchers)
            );
            RequestOrResponse request = new RequestOrResponse(
                    RequestKeys.FetchKey,
                    JsonSerDes.serialize(consumeRequest),
                    correlationId.getAndIncrement()
            );
            
            // Send request to partition leader
            RequestOrResponse response = socketClient.sendReceiveTcp(
                    request,
                    InetAddressAndPort.create(leader.host(), leader.port())
            );
            
            // Parse response and add messages to result
            ConsumeResponse consumeResponse = JsonSerDes.deserialize(
                    response.getMessageBodyJson(),
                    ConsumeResponse.class
            );
            
            for (Message message : consumeResponse.getMessages()) {
                result.put(new String(message.getKey()), new String(message.getValue()));
            }
            
            logger.info("Fetched " + consumeResponse.getMessages().size() + 
                       " messages from partition " + topicPartition.partition());
        }
        
        logger.info("Total messages consumed from " + topic + ": " + result.size());
        return result;
    }

    /**
     * Fetches metadata for a topic from any broker.
     * 
     * @param topic The topic name
     * @return Map of partition to its state info (leader, replicas)
     * @throws IOException if communication fails
     */
    private Map<TopicAndPartition, PartitionStateInfo> fetchTopicMetadata(String topic) throws IOException {
        TopicMetadataRequest metadataRequest = new TopicMetadataRequest(topic);
        RequestOrResponse request = new RequestOrResponse(
                RequestKeys.GetMetadataKey,
                JsonSerDes.serialize(metadataRequest),
                correlationId.getAndIncrement()
        );
        
        RequestOrResponse response = socketClient.sendReceiveTcp(request, bootstrapBroker);
        TopicMetadataResponse metadataResponse = JsonSerDes.deserialize(
                response.getMessageBodyJson(),
                TopicMetadataResponse.class
        );
        
        return metadataResponse.getTopicPartitions();
    }
}
