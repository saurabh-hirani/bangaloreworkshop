package com.workshop.network;

/**
 * Constants for different request types.
 * Each request type has a unique identifier.
 * 
 * Module 4 adds controller-to-broker communication:
 * - LeaderAndIsrKey: Controller tells brokers about partition leadership
 * - UpdateMetadataKey: Controller updates all brokers with cluster metadata
 */
public class RequestKeys {
    // Client-to-broker requests (Module 1)
    public static final short ProduceKey = 1;
    public static final short FetchKey = 2;
    
    // Controller-to-broker requests (Module 4)
    public static final short LeaderAndIsrKey = 4;
    public static final short UpdateMetadataKey = 6;
    
    // Client metadata requests (Module 4)
    public static final short GetMetadataKey = 8;
}

