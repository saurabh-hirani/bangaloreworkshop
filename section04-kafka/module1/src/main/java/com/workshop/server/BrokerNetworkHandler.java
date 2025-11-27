package com.workshop.server;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.network.InetAddressAndPort;
import com.workshop.network.RequestOrResponse;
import com.workshop.network.SocketIO;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * Handles network communication for the broker.
 * Accepts TCP connections and processes requests using SimpleKafkaApi.
 */
public class BrokerNetworkHandler {
    private static final Logger logger = Logger.getLogger(BrokerNetworkHandler.class.getName());

    private final int brokerId;
    private final String host;
    private final int port;
    private final SimpleKafkaApi kafkaApis;
    private TcpListener listener;

    public BrokerNetworkHandler(int brokerId, String host, int port, SimpleKafkaApi kafkaApis) {
        this.brokerId = brokerId;
        this.host = host;
        this.port = port;
        this.kafkaApis = kafkaApis;
    }

    /**
     * Starts the network listener thread.
     */
    public void startup() {
        listener = new TcpListener(InetAddressAndPort.create(host, port), kafkaApis, this);
        listener.start();
        logger.info("Started socket server on " + host + ":" + port);
    }

    /**
     * Shuts down the network listener.
     */
    public void shutdown() {
        logger.info("Shutting down");
        if (listener != null) {
            listener.shutdown();
        }
        logger.info("Shutdown completed");
    }

    /**
     * Sends a request to another broker and waits for response.
     * This is used for client-side communication.
     */
    public RequestOrResponse sendReceiveTcp(RequestOrResponse message, InetAddressAndPort to) {
        try (Socket clientSocket = new Socket(to.getAddress(), to.getPort())) {
            return new SocketIO<>(clientSocket, RequestOrResponse.class).requestResponse(message);
        } catch (Exception e) {
            throw new RuntimeException("Failed to send request to " + to, e);
        }
    }

    /**
     * TCP listener thread that accepts connections and spawns handler threads.
     */
    private static class TcpListener extends Thread {
        private static final Logger logger = Logger.getLogger(TcpListener.class.getName());

        private final InetAddressAndPort localEp;
        private final SimpleKafkaApi kafkaApis;
        private final BrokerNetworkHandler socketServer;
        private final AtomicBoolean isRunning = new AtomicBoolean(true);
        private ServerSocket serverSocket;

        public TcpListener(InetAddressAndPort localEp, SimpleKafkaApi kafkaApis, 
                          BrokerNetworkHandler socketServer) {
            this.localEp = localEp;
            this.kafkaApis = kafkaApis;
            this.socketServer = socketServer;
        }

        public void shutdown() {
            isRunning.set(false);
            try {
                if (serverSocket != null) {
                    serverSocket.close();
                }
            } catch (IOException e) {
                // Ignore
            }
        }

        @Override
        public void run() {
            try {
                serverSocket = new ServerSocket();
                serverSocket.bind(new InetSocketAddress(localEp.getAddress(), localEp.getPort()));
                logger.info("Listening on " + localEp);
                
                while (isRunning.get()) {
                    try {
                        Socket socket = serverSocket.accept();
                        new Thread(() -> processConnection(socket)).start();
                    } catch (IOException e) {
                        if (isRunning.get()) {
                            logger.warning("Error accepting connection: " + e.getMessage());
                        }
                    }
                }
            } catch (IOException e) {
                if (isRunning.get()) {
                    throw new RuntimeException("Failed to start listener", e);
                }
            }
        }

        /**
         * Processes a single client connection.
         * Reads request, processes it via kafkaApis, and sends response.
         */
        private void processConnection(Socket socket) {
            try {
                new SocketIO<>(socket, RequestOrResponse.class)
                    .readHandleRespond(request -> kafkaApis.handle(request));
            } catch (Exception e) {
                logger.warning("Error processing connection: " + e.getMessage());
                try {
                    socket.close();
                } catch (IOException ex) {
                    // Ignore
                }
            }
        }
    }
}

