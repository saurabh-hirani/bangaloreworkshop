package com.workshop.cluster;

import com.workshop.zookeeper.BrokerMetadata;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Request sent by controller to all brokers to update their cluster metadata cache.
 * 
 * This is critical for request routing:
 * - All brokers need to know which broker is the leader for each partition
 * - When a client asks any broker for metadata, it can respond with current leaders
 * - Clients then send produce/fetch requests to the correct leader broker
 * 
 * The UpdateMetadata request contains:
 * 1. List of all alive brokers in the cluster
 * 2. List of partition leadership assignments
 * 
 * Example scenario:
 * - Topic "orders" has 3 partitions
 * - Partition 0: Leader = Broker 1
 * - Partition 1: Leader = Broker 2
 * - Partition 2: Leader = Broker 3
 * 
 * Controller sends UpdateMetadata to ALL brokers (1, 2, 3)
 * Now every broker knows where each partition leader is located
 * 
 * When a client connects to Broker 2 and asks "who leads orders-0?"
 * Broker 2 can respond: "Broker 1" (from its metadata cache)
 * 
 * Reference implementation: distrib-broker-java UpdateMetadataRequest
 */
public final class UpdateMetadataRequest {
    private final List<BrokerMetadata> aliveBrokers;
    private final List<LeaderAndReplicas> leaderReplicas;

    /**
     * Creates an UpdateMetadata request.
     * 
     * @param aliveBrokers List of all currently alive brokers in the cluster
     * @param leaderReplicas List of partition leadership assignments
     */
    public UpdateMetadataRequest(List<BrokerMetadata> aliveBrokers,
                                 List<LeaderAndReplicas> leaderReplicas) {
        this.aliveBrokers = aliveBrokers;
        this.leaderReplicas = leaderReplicas;
    }

    // Default constructor for Jackson deserialization
    private UpdateMetadataRequest() {
        this(Collections.emptyList(), Collections.emptyList());
    }

    /**
     * @return List of all alive brokers
     */
    public List<BrokerMetadata> aliveBrokers() {
        return aliveBrokers;
    }

    /**
     * @return List of partition leadership assignments
     */
    public List<LeaderAndReplicas> leaderReplicas() {
        return leaderReplicas;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        var that = (UpdateMetadataRequest) obj;
        return Objects.equals(this.aliveBrokers, that.aliveBrokers) &&
                Objects.equals(this.leaderReplicas, that.leaderReplicas);
    }

    @Override
    public int hashCode() {
        return Objects.hash(aliveBrokers, leaderReplicas);
    }

    @Override
    public String toString() {
        return "UpdateMetadataRequest[" +
                "aliveBrokers=" + aliveBrokers + ", " +
                "leaderReplicas=" + leaderReplicas + ']';
    }
}

