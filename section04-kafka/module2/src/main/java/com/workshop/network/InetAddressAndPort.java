package com.workshop.network;

/**
 * Simple wrapper for network address (host:port).
 * Used for identifying broker endpoints.
 */
public class InetAddressAndPort {
    private final String address;
    private final int port;

    private InetAddressAndPort(String address, int port) {
        this.address = address;
        this.port = port;
    }

    public static InetAddressAndPort create(String address, int port) {
        return new InetAddressAndPort(address, port);
    }

    public String getAddress() {
        return address;
    }

    public int getPort() {
        return port;
    }

    @Override
    public String toString() {
        return "[" + address + ":" + port + "]";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        InetAddressAndPort that = (InetAddressAndPort) o;
        return port == that.port && address.equals(that.address);
    }

    @Override
    public int hashCode() {
        int result = address.hashCode();
        result = 31 * result + port;
        return result;
    }


    public static InetAddressAndPort parse(String key) {
        var parts = key.substring(1, key.length() - 1).split(",");
        return InetAddressAndPort.create(parts[0], Integer.valueOf(parts[1]));
    }

}

