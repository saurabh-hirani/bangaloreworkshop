package com.workshop.network;

import com.workshop.common.JsonSerDes;

import java.io.*;
import java.net.Socket;
import java.net.SocketException;
import java.util.function.Function;

/**
 * Handles reading and writing messages over a TCP socket.
 * 
 * Wire Protocol:
 * [4 bytes: message length][N bytes: JSON-serialized message]
 * 
 * This class handles both synchronous request-response and asynchronous server-side handling.
 */
public class SocketIO<T> {
    private final Socket clientSocket;
    private final Class<T> responseClass;

    public SocketIO(Socket clientSocket, Class<T> responseClass) throws SocketException {
        this.clientSocket = clientSocket;
        this.responseClass = responseClass;
        this.clientSocket.setSoTimeout(500000);
        this.clientSocket.setKeepAlive(true);
    }

    /**
     * Reads a request, applies a handler function, and writes the response.
     * Used on the server side to handle incoming requests.
     * 
     * @param handler Function that processes the request and returns a response
     * @throws IOException if I/O error occurs
     */
    public void readHandleRespond(Function<T, Object> handler) throws IOException {
        try {
            byte[] responseBytes = read(clientSocket);
            T message = JsonSerDes.deserialize(responseBytes, responseClass);
            
            // Apply handler synchronously
            Object response = handler.apply(message);
            
            // Write response
            write(clientSocket, JsonSerDes.serialize(response));
        } catch (Exception e) {
            // Log the error for debugging
            e.printStackTrace();
            // Re-throw to ensure proper error handling
            throw new IOException("Error handling request", e);
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                // Ignore close errors
            }
        }
    }

    /**
     * Synchronous request-response for client side.
     * Writes a request and waits for the response.
     * 
     * @param requestMessage The request to send
     * @return The response received
     * @throws IOException if I/O error occurs
     */
    public T requestResponse(T requestMessage) throws IOException {
        write(clientSocket, JsonSerDes.serialize(requestMessage));
        byte[] responseBytes = read(clientSocket);
        return JsonSerDes.deserialize(responseBytes, responseClass);
    }

    /**
     * Reads a length-prefixed message from the socket.
     * Format: [4 bytes: length][N bytes: message]
     */
    private byte[] read(Socket socket) throws IOException {
        InputStream inputStream = socket.getInputStream();
        DataInputStream dataInputStream = new DataInputStream(inputStream);
        int size = dataInputStream.readInt();
        byte[] responseBytes = new byte[size];
        dataInputStream.readFully(responseBytes);
        return responseBytes;
    }

    /**
     * Writes a length-prefixed message to the socket.
     * Format: [4 bytes: length][N bytes: message]
     */
    private void write(Socket socket, byte[] serializedMessage) throws IOException {
        OutputStream outputStream = socket.getOutputStream();
        DataOutputStream dataStream = new DataOutputStream(outputStream);
        dataStream.writeInt(serializedMessage.length);
        dataStream.write(serializedMessage);
        outputStream.flush();
    }

    /**
     * Creates a simple error response from an exception.
     */
    private Object createErrorResponse(Throwable exception) {
        // Return a RequestOrResponse with error details in messageBodyJson
        String errorMessage = exception.getMessage() != null ? exception.getMessage() : exception.getClass().getName();
        return new RequestOrResponse((short) -1, 
            errorMessage.getBytes(), 
            -1);
    }
}


