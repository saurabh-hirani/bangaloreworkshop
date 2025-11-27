package com.workshop.integration;

import com.workshop.client.SimpleConsumer;
import com.workshop.client.SimpleProducer;
import com.workshop.common.Config;
import com.workshop.common.TestUtils;
import com.workshop.network.InetAddressAndPort;
import com.workshop.server.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration test for the complete producer-consumer flow.
 * Tests end-to-end message production and consumption through a running server.
 */
public class ProducerConsumerTest {
    private Server server;
    private Config config;

    @BeforeEach
    public void setup() throws Exception {
        config = new Config(
            1,
            "localhost",
            TestUtils.choosePort(),
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        
        server = Server.create(config);
        server.startup();
        
        // Give server time to start
        Thread.sleep(500);
    }

    @AfterEach
    public void teardown() {
        if (server != null) {
            server.shutdown();
        }
    }

    @Test
    public void testProducerConsumerFlow() throws Exception {
        // Create partition before using it
        server.createPartition("orders", 0);

        SimpleProducer producer = new SimpleProducer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        // Produce a message
        long offset = producer.produce("orders", 0, "order1", "Product A");
        assertEquals(1, offset);

        // Produce another message
        long offset2 = producer.produce("orders", 0, "order2", "Product B");
        assertEquals(2, offset2);

        // Consume messages
        SimpleConsumer consumer = new SimpleConsumer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        Map<String, String> messages = consumer.consume("orders", 0, offset);
        assertEquals(2, messages.size());
        assertEquals("Product A", messages.get("order1"));
        assertEquals("Product B", messages.get("order2"));
    }

    @Test
    public void testMultiplePartitions() throws Exception {
        // Create multiple partitions
        server.createPartition("topic1", 0);
        server.createPartition("topic1", 1);
        server.createPartition("topic1", 2);

        SimpleProducer producer = new SimpleProducer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        // Produce to different partitions
        long offset0 = producer.produce("topic1", 0, "key0", "value0");
        long offset1 = producer.produce("topic1", 1, "key1", "value1");
        long offset2 = producer.produce("topic1", 2, "key2", "value2");

        assertEquals(1, offset0);
        assertEquals(1, offset1);
        assertEquals(1, offset2);

        // Consume from each partition
        SimpleConsumer consumer = new SimpleConsumer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        Map<String, String> messages0 = consumer.consume("topic1", 0, 1);
        Map<String, String> messages1 = consumer.consume("topic1", 1, 1);
        Map<String, String> messages2 = consumer.consume("topic1", 2, 1);

        assertEquals("value0", messages0.get("key0"));
        assertEquals("value1", messages1.get("key1"));
        assertEquals("value2", messages2.get("key2"));
    }

    @Test
    public void testConsumeFromSpecificOffset() throws Exception {
        server.createPartition("test-topic", 0);

        SimpleProducer producer = new SimpleProducer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        // Produce multiple messages
        producer.produce("test-topic", 0, "key1", "message1");
        producer.produce("test-topic", 0, "key2", "message2");
        producer.produce("test-topic", 0, "key3", "message3");
        producer.produce("test-topic", 0, "key4", "message4");

        // Consume from offset 2
        SimpleConsumer consumer = new SimpleConsumer(
            InetAddressAndPort.create("localhost", config.getPort())
        );

        Map<String, String> messages = consumer.consume("test-topic", 0, 2);
        assertEquals(3, messages.size());
        assertTrue(messages.containsKey("key2"));
        assertTrue(messages.containsKey("key3"));
        assertTrue(messages.containsKey("key4"));
    }
}

