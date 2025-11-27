package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * Response containing consumed messages as a map of key -> value.
 */
public class ConsumeResponse {
    private final List<Message> messages;

    @JsonCreator
    public ConsumeResponse(@JsonProperty("messages") List<Message> messages) {
        this.messages = messages;
    }

    public List<Message> getMessages() {
        return messages;
    }
}

