package com.workshop.log;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A log is an append-only sequence of messages stored on disk.
 * Each message is assigned a unique, monotonically increasing offset.
 * 
 * Binary Format:
 * 1. 4 bytes: total message length
 * 2. 4 bytes: key length (K)
 * 3. K bytes: key
 * 4. 4 bytes: value length (V)
 * 5. V bytes: value
 * 
 * This class is thread-safe for writes (using a lock) and lock-free for reads.
 */
public class Log {
    // Size constants for the binary format
    private static final int MESSAGE_SIZE_LENGTH = 4;  // 4 bytes for message size
    private static final int KEY_SIZE_LENGTH = 4;      // 4 bytes for key size
    private static final int VALUE_SIZE_LENGTH = 4;    // 4 bytes for value size

    // The next offset to be assigned (starts at 1)
    private final AtomicLong nextOffset = new AtomicLong(1);
    
    // Maps logical offset to physical file position
    private final Map<Long, Long> offsetIndex = new ConcurrentHashMap<>();
    
    // Lock for thread-safe writes (reads don't need locks)
    private final Lock lock = new ReentrantLock();
    
    // FileChannel for efficient I/O
    private final FileChannel channel;

    /**
     * Creates a new Log backed by the given file.
     * 
     * @param file The file to use for storing log messages
     * @throws IOException if the file cannot be opened
     */
    public Log(File file) throws IOException {
        this.channel = openChannel(file);
    }

    /**
     * Appends a message to the log and returns its offset.
     * This operation is thread-safe.
     * 
     * @param key The message key as bytes
     * @param value The message value as bytes
     * @return The offset assigned to this message
     * @throws IOException if write fails
     */
    public long append(byte[] key, byte[] value) throws IOException {
        lock.lock();
        try {
            // Get current file position before writing
            long position = channel.position();
            
            // Get and increment offset
            long offset = nextOffset.getAndIncrement();
            
            // Write the message to file
            writeToFile(key, value);
            
            // Store offset -> file position mapping
            offsetIndex.put(offset, position);
            
            return offset;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Overload to append using a Log.Message instance.
     */
    public long append(Message message) throws IOException {
        return append(message.key, message.value);
    }

    /**
     * Reads a single message at the given offset.
     * 
     * @param offset The offset of the message to read
     * @return The message at that offset
     * @throws IOException if the offset doesn't exist or read fails
     */
    public Message readSingleMessage(long offset) throws IOException {
        Long filePosition = offsetIndex.get(offset);
        if (filePosition == null) {
            throw new IOException("Offset " + offset + " does not exist in the log");
        }
        
        // Read message size
        int messageSize = readLength(filePosition);
        
        // Read the entire message
        ByteBuffer message = readMessage(filePosition, messageSize);
        
        // Extract key
        byte[] keyBytes = readKey(message);
        
        // Extract value
        byte[] valueBytes = readMessageValue(message);
        
        return new Message(keyBytes, valueBytes);
    }

    /**
     * Reads multiple messages in a range.
     * 
     * @param startOffset The first offset to read (inclusive)
     * @param maxOffset The last offset to read (inclusive)
     * @return List of messages in the range
     * @throws IOException if read fails
     */
    public List<Message> read(long startOffset, long maxOffset) throws IOException {
        List<Message> messages = new ArrayList<>();
        for (long i = startOffset; i <= maxOffset; i++) {
            try {
                messages.add(readSingleMessage(i));
            } catch (Exception e) {
                // Skip offsets that don't exist rather than failing
                continue;
            }
        }
        return messages;
    }

    /**
     * Returns the offset of the last message in the log.
     * 
     * @return The last offset, or 0 if log is empty
     */
    public long lastOffset() {
        return nextOffset.get() - 1;
    }

    /**
     * Opens a FileChannel for the given file.
     */
    private FileChannel openChannel(File file) throws IOException {
        RandomAccessFile randomAccessFile = new RandomAccessFile(file, "rw");
        return randomAccessFile.getChannel();
    }

    /**
     * Writes a key-value message to the file.
     * 
     * Format:
     * [4 bytes: total size][4 bytes: key size][key bytes][4 bytes: value size][value bytes]
     */
    private int writeToFile(byte[] key, byte[] value) throws IOException {
        // Calculate total message size (excluding the message size field itself)
        int messageSize = KEY_SIZE_LENGTH + key.length + VALUE_SIZE_LENGTH + value.length;
        
        // Allocate buffer for entire message
        ByteBuffer buffer = ByteBuffer.allocate(MESSAGE_SIZE_LENGTH + messageSize);
        
        // Write message size
        buffer.putInt(messageSize);
        
        // Write key size and key
        buffer.putInt(key.length);
        buffer.put(key);
        
        // Write value size and value
        buffer.putInt(value.length);
        buffer.put(value);
        
        // Flip buffer for writing
        buffer.flip();
        
        // Write to channel
        int written = 0;
        while (written < sizeInBytes(buffer)) {
            written += channel.write(buffer);
        }
        //fsync

        return written;

        //crash
    }

    /**
     * Reads the message size at a given file position.
     */
    private int readLength(long fileLocation) throws IOException {
        ByteBuffer length = ByteBuffer.allocate(MESSAGE_SIZE_LENGTH);
        channel.read(length, fileLocation);
        length.flip();
        return length.getInt();
    }

    /**
     * Reads the message content (excluding the message size field).
     */
    private ByteBuffer readMessage(long fileLocation, int recordSize) throws IOException {
        ByteBuffer records = ByteBuffer.allocate(recordSize);
        channel.read(records, fileLocation + MESSAGE_SIZE_LENGTH);
        records.flip();
        return records;
    }

    /**
     * Extracts the key from a message buffer.
     */
    private byte[] readKey(ByteBuffer message) {
        int keySize = message.getInt();
        byte[] key = new byte[keySize];
        message.get(key);
        return key;
    }

    /**
     * Extracts the value from a message buffer.
     */
    private byte[] readMessageValue(ByteBuffer message) {
        int messageSize = message.getInt();
        byte[] messageBytes = new byte[messageSize];
        message.get(messageBytes);
        return messageBytes;
    }

    /**
     * Returns the size of a ByteBuffer in bytes.
     */
    private int sizeInBytes(ByteBuffer buffer) {
        return buffer.limit();
    }

    /**
     * Represents a single message in the log.
     */
    public static class Message {
        public final byte[] key;
        public final byte[] value;

        public Message(byte[] key, byte[] value) {
            this.key = key;
            this.value = value;
        }
    }
}

