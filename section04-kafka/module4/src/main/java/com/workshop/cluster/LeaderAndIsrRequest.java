package com.workshop.cluster;

import java.util.Collections;
import java.util.List;

/**
 * Request sent by controller to brokers to inform them about partition leadership.
 * 
 * This is the most important request in Kafka's replication protocol:
 * - Controller sends this when a new topic is created
 * - Controller sends this when a leader fails (to elect new leader)
 * - Controller sends this when replicas are reassigned
 * 
 * When a broker receives this request:
 * 1. For partitions where it's the leader: Start accepting writes
 * 2. For partitions where it's a follower: Start replication from leader
 * 
 * Example:
 * Topic: orders, Partition: 0
 * Leader: Broker 1
 * Replicas: [Broker 1, Broker 2, Broker 3]
 * 
 * - Broker 1 receives this → becomes leader
 * - Broker 2 receives this → starts fetching from Broker 1
 * - Broker 3 receives this → starts fetching from Broker 1
 * 
 * Reference implementation: distrib-broker-java LeaderAndReplicaRequest
 */
public final class LeaderAndIsrRequest {
    private final List<LeaderAndReplicas> leaderReplicas;

    /**
     * Creates a LeaderAndIsr request.
     * 
     * @param leaderReplicas List of partition leadership assignments
     */
    public LeaderAndIsrRequest(List<LeaderAndReplicas> leaderReplicas) {
        this.leaderReplicas = leaderReplicas;
    }

    // Default constructor for Jackson deserialization
    private LeaderAndIsrRequest() {
        this(Collections.emptyList());
    }

    /**
     * @return List of leader and replica assignments
     */
    public List<LeaderAndReplicas> leaderReplicas() {
        return leaderReplicas;
    }

    @Override
    public String toString() {
        return "LeaderAndIsrRequest[leaderReplicas=" + leaderReplicas + ']';
    }
}

