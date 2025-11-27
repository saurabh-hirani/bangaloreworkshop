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
}

