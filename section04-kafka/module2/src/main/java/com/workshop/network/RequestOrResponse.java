package com.workshop.network;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a request or response message sent over the network.
 * Each message has:
 * - requestId: identifies the type of request (e.g., produce, fetch)
 * - messageBodyJson: the serialized payload
 * - correlationId: used to match requests with responses
 */
public class RequestOrResponse {
    private final short requestId;
    private final byte[] messageBodyJson;
    private final int correlationId;

    @JsonCreator
    public RequestOrResponse(
            @JsonProperty("requestId") short requestId, 
            @JsonProperty("messageBodyJson") byte[] messageBodyJson, 
            @JsonProperty("correlationId") int correlationId) {
        this.requestId = requestId;
        this.messageBodyJson = messageBodyJson;
        this.correlationId = correlationId;
    }

    public short getRequestId() {
        return requestId;
    }

    public byte[] getMessageBodyJson() {
        return messageBodyJson;
    }

    public int getCorrelationId() {
        return correlationId;
    }
}

