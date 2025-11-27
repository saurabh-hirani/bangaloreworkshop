package com.workshop.zookeeper;

import java.util.Objects;

/**
 * Metadata about a broker that gets stored in ZooKeeper.
 * This is registered as an ephemeral node at /brokers/ids/{brokerId}
 * 
 * When the broker disconnects or crashes, the ephemeral node is automatically
 * removed by ZooKeeper, allowing the cluster to detect broker failures.
 */
public class BrokerMetadata {
    private final int id;
    private final String host;
    private final int port;

    public BrokerMetadata(int id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
    }

    // Default constructor for Jackson deserialization
    private BrokerMetadata() {
        this(-1, "", -1);
    }

    public int id() {
        return id;
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        BrokerMetadata that = (BrokerMetadata) obj;
        return this.id == that.id &&
                Objects.equals(this.host, that.host) &&
                this.port == that.port;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, host, port);
    }

    @Override
    public String toString() {
        return "Broker[id=" + id + ", host=" + host + ", port=" + port + "]";
    }
}

