package com.workshop.network;

import java.io.IOException;
import java.net.Socket;

/**
 * Client for sending synchronous TCP requests to brokers.
 * 
 * Used by producers and consumers to communicate with brokers.
 * Each request opens a new socket connection.
 */
public class SocketClient {

    /**
     * Sends a request to a broker and waits for the response.
     * 
     * @param message The request to send
     * @param to The broker address
     * @return The response from the broker
     * @throws IOException if communication fails
     */
    public RequestOrResponse sendReceiveTcp(RequestOrResponse message, InetAddressAndPort to) throws IOException {
        try (Socket clientSocket = new Socket(to.getAddress(), to.getPort())) {
            SocketIO<RequestOrResponse> socketIO = new SocketIO<>(clientSocket, RequestOrResponse.class);
            return socketIO.requestResponse(message);
        }
    }
}

