package com.workshop.common;

import java.util.List;

/**
 * Configuration for a Kafka broker.
 * For Module 2, includes ZooKeeper connection settings for broker registration.
 */
public class Config {
    private final int brokerId;
    private final String hostName;
    private final int port;
    private final String zkConnect;
    private final List<String> logDirs;
    
    // ZooKeeper timeout settings
    private final int zkSessionTimeoutMs;
    private final int zkConnectionTimeoutMs;

    /**
     * Creates a new broker configuration.
     * 
     * @param brokerId Unique identifier for this broker
     * @param hostName Hostname or IP address where the broker listens
     * @param port Port number where the broker listens
     * @param zkConnect ZooKeeper connection string (e.g., "localhost:2181")
     * @param logDirs List of directories where log files are stored
     * @throws IllegalArgumentException if logDirs is empty
     */
    public Config(int brokerId, String hostName, int port, String zkConnect, List<String> logDirs) {
        this(brokerId, hostName, port, zkConnect, logDirs, 6000, 6000);
    }

    /**
     * Creates a new broker configuration with custom ZooKeeper timeouts.
     */
    public Config(int brokerId, String hostName, int port, String zkConnect, 
                  List<String> logDirs, int zkSessionTimeoutMs, int zkConnectionTimeoutMs) {
        if (logDirs == null || logDirs.isEmpty()) {
            throw new IllegalArgumentException("logDirs cannot be empty");
        }
        this.brokerId = brokerId;
        this.hostName = hostName;
        this.port = port;
        this.zkConnect = zkConnect;
        this.logDirs = logDirs;
        this.zkSessionTimeoutMs = zkSessionTimeoutMs;
        this.zkConnectionTimeoutMs = zkConnectionTimeoutMs;
    }

    public int getBrokerId() {
        return brokerId;
    }

    public String getHostName() {
        return hostName;
    }

    public int getPort() {
        return port;
    }

    public String getZkConnect() {
        return zkConnect;
    }

    public List<String> getLogDirs() {
        return logDirs;
    }

    public int getZkSessionTimeoutMs() {
        return zkSessionTimeoutMs;
    }

    public int getZkConnectionTimeoutMs() {
        return zkConnectionTimeoutMs;
    }
}

