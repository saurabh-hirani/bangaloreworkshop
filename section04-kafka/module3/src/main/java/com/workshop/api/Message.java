package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class Message {
    private final byte[] key;
    private final byte[] value;

    @JsonCreator
    public Message(@JsonProperty("key") byte[] key,
                   @JsonProperty("value") byte[] value) {
        this.key = key;
        this.value = value;
    }

    public byte[] getKey() {
        return key;
    }

    public byte[] getValue() {
        return value;
    }
}

