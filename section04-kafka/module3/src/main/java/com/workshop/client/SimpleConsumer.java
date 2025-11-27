package com.workshop.client;

import com.workshop.api.ConsumeRequest;
import com.workshop.api.ConsumeResponse;
import com.workshop.api.Message;
import com.workshop.common.JsonSerDes;
import com.workshop.common.TopicAndPartition;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestKeys;
import com.workshop.network.RequestOrResponse;
import com.workshop.network.SocketIO;

import java.net.Socket;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Simple consumer client for reading messages from a broker.
 */
public class SimpleConsumer {
    private final InetAddressAndPort brokerAddress;

    public SimpleConsumer(InetAddressAndPort brokerAddress) {
        this.brokerAddress = brokerAddress;
    }

    /**
     * Consumes messages from a specific topic and partition starting at an offset.
     * 
     * @param topic The topic name
     * @param partition The partition number
     * @param offset The offset to start reading from
     * @return Map of message keys to values
     */
    public Map<String, String> consume(String topic, int partition, long offset) {
        try {
            ConsumeRequest consumeRequest = new ConsumeRequest(
                new TopicAndPartition(topic, partition),
                offset
            );

            RequestOrResponse request = new RequestOrResponse(
                RequestKeys.FetchKey,
                JsonSerDes.serialize(consumeRequest),
                0
            );

            // Send request and get response
            try (Socket socket = new Socket(brokerAddress.getAddress(), brokerAddress.getPort())) {
                SocketIO<RequestOrResponse> socketIO = new SocketIO<>(socket, RequestOrResponse.class);
                RequestOrResponse response = socketIO.requestResponse(request);

                ConsumeResponse consumeResponse = JsonSerDes.deserialize(
                    response.getMessageBodyJson(),
                    ConsumeResponse.class
                );

                Map<String, String> out = new LinkedHashMap<>();
                for (Message m : consumeResponse.getMessages()) {
                    out.put(new String(m.getKey()), new String(m.getValue()));
                }
                return out;
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to consume messages", e);
        }
    }
}

