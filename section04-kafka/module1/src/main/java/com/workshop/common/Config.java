package com.workshop.common;

import java.util.List;

/**
 * Configuration for a Kafka broker.
 * For Module 1, we keep it simple with just the basics needed for log storage and networking.
 */
public class Config {
    private final int brokerId;
    private final String hostName;
    private final int port;
    private final List<String> logDirs;

    /**
     * Creates a new broker configuration.
     * 
     * @param brokerId Unique identifier for this broker
     * @param hostName Hostname or IP address where the broker listens
     * @param port Port number where the broker listens
     * @param logDirs List of directories where log files are stored
     * @throws IllegalArgumentException if logDirs is empty
     */
    public Config(int brokerId, String hostName, int port, List<String> logDirs) {
        if (logDirs == null || logDirs.isEmpty()) {
            throw new IllegalArgumentException("logDirs cannot be empty");
        }
        this.brokerId = brokerId;
        this.hostName = hostName;
        this.port = port;
        this.logDirs = logDirs;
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

    public List<String> getLogDirs() {
        return logDirs;
    }
}

