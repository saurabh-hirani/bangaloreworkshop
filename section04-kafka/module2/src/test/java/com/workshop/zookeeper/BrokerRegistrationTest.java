package com.workshop.zookeeper;

import com.workshop.broker.Broker;
import com.workshop.common.ZookeeperTestHarness;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for broker registration with ZooKeeper.
 */
public class BrokerRegistrationTest extends ZookeeperTestHarness {

    @Test
    public void testBrokerRegistersWithZooKeeper() {
        Broker broker = newBroker(1, zkConnectAddress);
        broker.startup();

        // Verify broker is registered in ZooKeeper
        Set<Integer> brokerIds = zookeeperClient.getAllBrokerIds();
        assertTrue(brokerIds.contains(1), "Broker should be registered");

        broker.shutdown();
    }

    @Test
    public void testMultipleBrokersRegister() {
        Broker broker1 = newBroker(1, zkConnectAddress);
        Broker broker2 = newBroker(2, zkConnectAddress);
        Broker broker3 = newBroker(3, zkConnectAddress);
        Broker broker4 = newBroker(4, zkConnectAddress);

        broker1.startup();
        broker2.startup();
        broker3.startup();
        broker4.startup();

        // Verify all brokers are registered
        Set<Integer> brokerIds = zookeeperClient.getAllBrokerIds();
        assertEquals(4, brokerIds.size(), "All 3 brokers should be registered");
        assertTrue(brokerIds.contains(1));
        assertTrue(brokerIds.contains(2));
        assertTrue(brokerIds.contains(3));

        broker1.shutdown();
        broker2.shutdown();
        broker3.shutdown();
        //broker3->zookeeper delay messages by 20 seconds. //drop one way connection

        brokerIds = zookeeperClient.getAllBrokerIds();
        assertEquals(1, brokerIds.size(), "All 1 brokers should be registered");
    }

    @Test
    public void testBrokerMetadataIsStored() {
        Broker broker = newBroker(42, zkConnectAddress);
        broker.startup();

        // Verify broker metadata can be retrieved
        BrokerMetadata metadata = zookeeperClient.getBrokerInfo(42);
        assertNotNull(metadata);
        assertEquals(42, metadata.id());
        assertNotNull(metadata.host());
        assertTrue(metadata.port() > 0);

        broker.shutdown();
    }

    @Test
    public void testEphemeralNodeRemovedOnShutdown() throws InterruptedException {
        Broker broker = newBroker(5, zkConnectAddress);
        broker.startup();

        // Verify broker is registered
        Set<Integer> brokerIds = zookeeperClient.getAllBrokerIds();
        assertTrue(brokerIds.contains(5), "Broker should be registered");

        // Shutdown broker
        broker.shutdown();

        // Give ZooKeeper a moment to process the ephemeral node deletion
        Thread.sleep(100);

        // Verify broker is no longer registered
        brokerIds = zookeeperClient.getAllBrokerIds();
        assertFalse(brokerIds.contains(5), "Broker should be deregistered after shutdown");
    }

    @Test
    public void testGetAllBrokers() {
        Broker broker1 = newBroker(10, zkConnectAddress);
        Broker broker2 = newBroker(20, zkConnectAddress);

        broker1.startup();
        broker2.startup();

        // Get all broker metadata
        Set<BrokerMetadata> brokers = zookeeperClient.getAllBrokers();
        assertEquals(2, brokers.size());

        // Verify broker IDs
        Set<Integer> ids = Set.of(
            brokers.stream().mapToInt(BrokerMetadata::id).toArray()[0],
            brokers.stream().mapToInt(BrokerMetadata::id).toArray()[1]
        );
        assertTrue(ids.contains(10));
        assertTrue(ids.contains(20));

        broker1.shutdown();
        broker2.shutdown();
    }
}

