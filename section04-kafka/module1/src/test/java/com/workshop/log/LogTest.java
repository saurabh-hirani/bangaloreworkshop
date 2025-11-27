package com.workshop.log;

import com.workshop.common.TestUtils;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Test suite for the Log class.
 * These tests verify the core functionality of message storage and retrieval.
 */
public class LogTest {

    @Test
    public void appendsMessages() throws IOException {
        Log log = new Log(TestUtils.tempFile());
        
        // Append first message
        long offset = log.append("key".getBytes(), "value".getBytes());
        assertEquals(1, offset);
        
        // Append second message
        long offset2 = log.append("key1".getBytes(), "value1".getBytes());
        assertEquals(2, offset2);
        
        // Append third message
        long offset3 = log.append("key2".getBytes(), "value2".getBytes());
        assertEquals(3, offset3);

        // Read first message
        Log.Message message = log.readSingleMessage(offset);
        assertEquals("value", new String(message.value));
        assertEquals("key", new String(message.key));

        // Read third message
        Log.Message message2 = log.readSingleMessage(offset3);
        assertEquals("value2", new String(message2.value));
        assertEquals("key2", new String(message2.key));

        // Read third message again (should be idempotent)
        Log.Message message3 = log.readSingleMessage(offset3);
        assertEquals("value2", new String(message3.value));
        assertEquals("key2", new String(message3.key));
    }
}

