package com.workshop.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
/**
 * Response containing the offset assigned to a produced message.
 */
public class ProduceResponse {
    private final long offset;

    @JsonCreator
    public ProduceResponse(@JsonProperty("offset") long offset) {
        this.offset = offset;
    }

    public long getOffset() {
        return offset;
    }
}

