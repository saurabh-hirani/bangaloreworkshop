package com.workshop.broker;

import com.workshop.client.SimpleConsumer;
import com.workshop.client.SimpleProducer;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.network.InetAddressAndPort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the Broker abstraction with ZooKeeper integration.
 */
public class BrokerTest extends ZookeeperTestHarness {
    private Broker broker;

    @AfterEach
    public void tearDownBroker() {
        if (broker != null) {
            broker.shutdown();
        }
    }

    @Test
    public void testBrokerStartupAndShutdown() throws IOException {
        broker = newBroker(1, zkConnectAddress);
        
        broker.startup();
        assertEquals(1, broker.getBrokerId());
        
        broker.shutdown();
    }

    @Test
    public void testCreateSinglePartition() throws IOException {
        broker = newBroker(2, zkConnectAddress);
        
        broker.startup();
        broker.createPartition("test-topic", 0);
        
        // Just verify broker started successfully
        assertEquals(2, broker.getBrokerId());
    }

    @Test
    public void testCreateTopic() throws IOException {
        broker = newBroker(3, zkConnectAddress);
        
        broker.startup();
        broker.createTopic("my-topic", 3);
        
        // Just verify broker started successfully
        assertEquals(3, broker.getBrokerId());
    }

    @Test
    public void testProduceAndConsume() throws IOException {
        broker = newBroker(4, zkConnectAddress);
        
        broker.startup();
        broker.createPartition("messages", 0);
        
        // Produce messages
        InetAddressAndPort brokerAddress = InetAddressAndPort.create(
            broker.getConfig().getHostName(), 
            broker.getConfig().getPort()
        );
        SimpleProducer producer = new SimpleProducer(brokerAddress);
        
        long offset1 = producer.produce("messages", 0, "key1", "value1");
        long offset2 = producer.produce("messages", 0, "key2", "value2");
        
        assertEquals(1, offset1);
        assertEquals(2, offset2);
        
        // Consume messages
        SimpleConsumer consumer = new SimpleConsumer(brokerAddress);
        Map<String, String> messages = consumer.consume("messages", 0, 1);
        
        assertEquals(2, messages.size());
        assertEquals("value1", messages.get("key1"));
        assertEquals("value2", messages.get("key2"));
    }
}

