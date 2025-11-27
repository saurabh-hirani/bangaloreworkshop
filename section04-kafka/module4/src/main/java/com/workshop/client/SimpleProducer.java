package com.workshop.client;

import com.workshop.api.Message;
import com.workshop.api.ProduceRequest;
import com.workshop.api.ProduceResponse;
import com.workshop.api.TopicMetadataRequest;
import com.workshop.api.TopicMetadataResponse;
import com.workshop.cluster.PartitionStateInfo;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.common.Utils;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.network.SocketClient;
import com.workshop.zookeeper.BrokerMetadata;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/**
 * Simple producer client for sending messages to Kafka-like broker.
 * 
 * Workflow:
 * 1. Producer connects to bootstrap broker
 * 2. Fetches topic metadata (partition count, leaders)
 * 3. Hashes message key to determine partition
 * 4. Sends produce request directly to partition leader
 * 5. Returns the offset where message was written
 * 
 * Example usage:
 * <pre>
 * InetAddressAndPort bootstrap = InetAddressAndPort.create("localhost", 9092);
 * SimpleProducer producer = new SimpleProducer(bootstrap);
 * long offset = producer.produce("orders", "order-123", "product data");
 * System.out.println("Message written at offset: " + offset);
 * </pre>
 */
public class SimpleProducer {
    private static final Logger logger = Logger.getLogger(SimpleProducer.class.getName());

    private final InetAddressAndPort bootstrapBroker;
    private final SocketClient socketClient;
    private final AtomicInteger correlationId = new AtomicInteger(0);

    /**
     * Creates a producer with the given bootstrap broker.
     * 
     * @param bootstrapBroker Any broker in the cluster (used to fetch metadata)
     */
    public SimpleProducer(InetAddressAndPort bootstrapBroker) {
        this(bootstrapBroker, new SocketClient());
    }

    /**
     * Creates a producer with custom socket client (useful for testing).
     * 
     * @param bootstrapBroker Bootstrap broker address
     * @param socketClient Custom socket client
     */
    public SimpleProducer(InetAddressAndPort bootstrapBroker, SocketClient socketClient) {
        this.bootstrapBroker = bootstrapBroker;
        this.socketClient = socketClient;
    }

    /**
     * Produces a message to the specified topic.
     * 
     * Steps:
     * 1. Fetch topic metadata (which partitions exist, who are the leaders)
     * 2. Hash the key to determine which partition to use
     * 3. Send the message to the leader of that partition
     * 4. Return the offset where the message was stored
     * 
     * @param topic The topic name
     * @param key The message key (used for partitioning)
     * @param message The message value
     * @return The offset where the message was written
     * @throws IOException if communication fails
     */
    public long produce(String topic, String key, String message) throws IOException {
        // Step 1: Fetch topic metadata
        Map<TopicAndPartition, PartitionStateInfo> topicPartitions = fetchTopicMetadata(topic);
        
        if (topicPartitions.isEmpty()) {
            throw new IllegalArgumentException("Topic " + topic + " not found or has no partitions");
        }
        
        // Step 2: Determine which partition to use
        int partitionId = partitionFor(key, topicPartitions.size());
        TopicAndPartition topicPartition = new TopicAndPartition(topic, partitionId);
        
        // Step 3: Find the leader for this partition
        BrokerMetadata leaderBroker = leaderFor(topic, partitionId, topicPartitions);
        
        logger.info("Producing message to topic=" + topic + ", partition=" + partitionId + 
                   ", leader=broker" + leaderBroker.id());
        
        // Step 4: Create and send produce request
        Message msg = new Message(key.getBytes(), message.getBytes());
        ProduceRequest produceRequest = new ProduceRequest(topicPartition, msg);
        RequestOrResponse request = new RequestOrResponse(
                RequestKeys.ProduceKey,
                JsonSerDes.serialize(produceRequest),
                correlationId.getAndIncrement()
        );
        
        RequestOrResponse response = socketClient.sendReceiveTcp(
                request,
                InetAddressAndPort.create(leaderBroker.host(), leaderBroker.port())
        );
        
        // Step 5: Parse and return the offset
        ProduceResponse produceResponse = JsonSerDes.deserialize(
                response.getMessageBodyJson(),
                ProduceResponse.class
        );
        
        long offset = produceResponse.getOffset();
        logger.info("Message written to " + topic + "-" + partitionId + " at offset " + offset);
        
        return offset;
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

    /**
     * Determines which partition a key should go to using consistent hashing.
     * 
     * @param key The message key
     * @param numPartitions Number of partitions for the topic
     * @return The partition ID (0 to numPartitions-1)
     */
    public int partitionFor(String key, int numPartitions) {
        BigInteger hash = Utils.hash(key.getBytes());
        return hash.divideAndRemainder(BigInteger.valueOf(numPartitions))[1].intValue();
    }

    /**
     * Finds the leader broker for a specific partition.
     * 
     * @param topicName The topic name
     * @param partitionId The partition ID
     * @param topicPartitions The metadata map
     * @return The leader broker for this partition
     */
    public BrokerMetadata leaderFor(String topicName, int partitionId, 
                                    Map<TopicAndPartition, PartitionStateInfo> topicPartitions) {
        TopicAndPartition tp = new TopicAndPartition(topicName, partitionId);
        PartitionStateInfo info = topicPartitions.get(tp);
        
        if (info == null) {
            throw new IllegalStateException("No metadata found for " + tp);
        }
        
        return info.getLeaderBroker();
    }
}
