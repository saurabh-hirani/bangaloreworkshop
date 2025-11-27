package com.workshop.common;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.Random;

/**
 * Utility methods for testing.
 */
public class TestUtils {
    private static final Random random = new Random();

    /**
     * Chooses an available port by binding to port 0 and checking what port was assigned.
     * 
     * @return An available port number
     */
    public static int choosePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new RuntimeException("Failed to find available port", e);
        }
    }

    /**
     * Creates a temporary directory for testing.
     * The directory will be deleted on JVM exit.
     * 
     * @return A temporary directory
     */
    public static File tempDir() {
        return tempDir("kafka-");
    }

    /**
     * Creates a temporary directory with a given prefix.
     * 
     * @param prefix The prefix for the directory name
     * @return A temporary directory
     */
    public static File tempDir(String prefix) {
        String tmpDir = System.getProperty("java.io.tmpdir");
        File dir = new File(tmpDir, prefix + random.nextInt(1000000));
        dir.mkdirs();
        dir.deleteOnExit();
        return dir;
    }

    /**
     * Creates a temporary file for testing.
     * The file will be deleted on JVM exit.
     * 
     * @return A temporary file
     * @throws IOException if file creation fails
     */
    public static File tempFile() throws IOException {
        File file = File.createTempFile("kafka", ".tmp");
        file.deleteOnExit();
        return file;
    }
}

