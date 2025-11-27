package com.workshop.client;

import com.workshop.api.ProduceRequest;
import com.workshop.api.ProduceResponse;
import com.workshop.api.Message;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.network.SocketIO;

import java.net.Socket;

/**
 * Simple producer client for sending messages to a broker.
 */
public class SimpleProducer {
    private final InetAddressAndPort brokerAddress;

    public SimpleProducer(InetAddressAndPort brokerAddress) {
        this.brokerAddress = brokerAddress;
    }

    /**
     * Produces a message to a specific topic and partition.
     * 
     * @param topic The topic name
     * @param partition The partition number
     * @param key The message key
     * @param message The message value
     * @return The offset assigned to the message
     */
    public long produce(String topic, int partition, String key, String message) {
        return produce(topic, partition, new Message(key.getBytes(), message.getBytes()));
    }

    /**
     * Overload accepting a Message DTO directly.
     */
    public long produce(String topic, int partition, Message message) {
        try {
            ProduceRequest produceRequest = new ProduceRequest(
                new TopicAndPartition(topic, partition),
                message
            );

            RequestOrResponse request = new RequestOrResponse(
                RequestKeys.ProduceKey,
                JsonSerDes.serialize(produceRequest),
                0
            );

            // Send request and get response
            try (Socket socket = new Socket(brokerAddress.getAddress(), brokerAddress.getPort())) {
                SocketIO<RequestOrResponse> socketIO = new SocketIO<>(socket, RequestOrResponse.class);
                RequestOrResponse response = socketIO.requestResponse(request);

                ProduceResponse produceResponse = JsonSerDes.deserialize(
                    response.getMessageBodyJson(),
                    ProduceResponse.class
                );

                return produceResponse.getOffset();
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to produce message", e);
        }
    }
}

