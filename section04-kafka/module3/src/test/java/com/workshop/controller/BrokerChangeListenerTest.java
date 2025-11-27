package com.workshop.controller;

import com.workshop.api.SimpleKafkaApi;
import com.workshop.common.Config;
import com.workshop.common.Networks;
import com.workshop.common.TestUtils;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.server.BrokerNetworkHandler;
import com.workshop.server.Server;
import com.workshop.zookeeper.BrokerMetadata;
import com.workshop.zookeeper.ZookeeperClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for BrokerChangeListener.
 * 
 * These tests verify that the controller correctly detects and handles:
 * - New brokers joining the cluster
 * - Brokers failing or leaving the cluster
 * - Concurrent broker changes
 */
public class BrokerChangeListenerTest extends ZookeeperTestHarness {
    
    private ZookeeperClient zkClient1;
    private ZookeeperClient zkClient2;
    private ZookeeperClient zkClient3;
    private ZkController controller;
    private BrokerNetworkHandler networkHandler;
    private Server server;

    @BeforeEach
    public void setUp() throws Exception {
        // Call parent setup to start embedded ZooKeeper
        super.setUp();
        
        // Create config for broker 0
        Config config0 = new Config(
            0, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        
        // Create server using factory method
        server = Server.create(config0);
        networkHandler = new BrokerNetworkHandler(0, config0.getHostName(), config0.getPort(), server.getKafkaApis());
        
        // Create ZK client for broker 0 (will be controller)
        zkClient1 = new ZookeeperClient(config0);
        
        // Create and start controller
        controller = new ZkController(zkClient1, 0, networkHandler);
        zkClient1.registerSelf();
    }

    @AfterEach
    public void tearDown() {
        if (zkClient3 != null) {
            zkClient3.close();
        }
        if (zkClient2 != null) {
            zkClient2.close();
        }
        if (zkClient1 != null) {
            zkClient1.close();
        }
        if (networkHandler != null) {
            networkHandler.shutdown();
        }
        if (server != null) {
            server.shutdown();
        }
        // Call parent teardown to stop embedded ZooKeeper
        try {
            super.tearDown();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testBrokerJoinDetection() throws Exception {
        // Elect broker 0 as controller
        controller.startup();
        assertEquals(0, controller.getCurrentLeaderId(), "Broker 0 should be controller");

        // Verify initial state - only broker 0 is live
        assertEquals(Set.of(0), controller.getCurrentLiveBrokerIds());
        
        // Create and register broker 1
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Wait for listener to be notified
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().contains(1), "waiting for broker to be detected");
        // Verify broker 1 was detected
        Set<Integer> liveBrokers = controller.getCurrentLiveBrokerIds();
        assertEquals(2, liveBrokers.size(), "Should have 2 brokers");
        assertTrue(liveBrokers.contains(0), "Should contain broker 0");
        assertTrue(liveBrokers.contains(1), "Should contain broker 1");
        
        // Verify broker metadata was updated
        Set<BrokerMetadata> brokerMetadata = controller.getLiveBrokers();
        assertEquals(2, brokerMetadata.size());
    }

    @Test
    public void testBrokerFailureDetection() throws Exception {
        // Start with two brokers
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Elect broker 0 as controller
        controller.startup();

        TestUtils.waitUntilTrue(()-> controller.getCurrentLiveBrokerIds().size() == 2, "Waiting for controller to be initialised");
        
        // Verify both brokers are registered
        assertEquals(Set.of(0, 1), controller.getCurrentLiveBrokerIds());
        
        // Simulate broker 1 failure by closing its ZK connection
        zkClient2.close();
        zkClient2 = null;

        TestUtils.waitUntilTrue(()-> controller.getCurrentLiveBrokerIds().size() == 1, "Waiting for controller to be initialised");


        // Verify broker 1 was removed
        Set<Integer> liveBrokers = controller.getCurrentLiveBrokerIds();
        assertEquals(1, liveBrokers.size(), "Should have 1 broker after failure");
        assertTrue(liveBrokers.contains(0), "Should still contain broker 0");
        assertFalse(liveBrokers.contains(1), "Should not contain failed broker 1");
    }

    @Test
    public void testMultipleBrokerJoins() throws Exception {
        // Elect broker 0 as controller
        controller.startup();
        
        // Register brokers 1, 2, 3
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        zkClient3 = new ZookeeperClient(new Config(
            2, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient3.registerSelf();
        
        ZookeeperClient zkClient4 = new ZookeeperClient(new Config(
            3, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient4.registerSelf();
        
        // Wait for all brokers to be detected
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 4, "Waiting for all 4 brokers to be detected");

        // Verify all brokers were detected
        Set<Integer> liveBrokers = controller.getCurrentLiveBrokerIds();
        assertEquals(4, liveBrokers.size(), "Should have 4 brokers");
        assertTrue(liveBrokers.containsAll(List.of(0, 1, 2, 3)));
        
        // Cleanup
        zkClient4.close();
    }

    @Test
    public void testMultipleBrokerFailures() throws Exception {
        // Start with three brokers
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        zkClient3 = new ZookeeperClient(new Config(
            2, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient3.registerSelf();
        
        // Elect broker 0 as controller
        controller.startup();
        
        // Wait for controller to discover all three brokers
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 3, "Waiting for controller to discover all 3 brokers");
        
        // Verify all three brokers are registered
        assertEquals(Set.of(0, 1, 2), controller.getCurrentLiveBrokerIds());
        
        // Simulate failures of brokers 1 and 2
        zkClient2.close();
        zkClient2 = null;
        zkClient3.close();
        zkClient3 = null;
        
        // Wait for failures to be detected
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 1, "Waiting for broker failures to be detected");
        
        // Verify only broker 0 remains
        Set<Integer> liveBrokers = controller.getCurrentLiveBrokerIds();
        assertEquals(1, liveBrokers.size(), "Should have 1 broker after failures");
        assertTrue(liveBrokers.contains(0), "Should still contain broker 0");
        assertFalse(liveBrokers.contains(1), "Should not contain failed broker 1");
        assertFalse(liveBrokers.contains(2), "Should not contain failed broker 2");
    }

    @Test
    public void testBrokerRejoinAfterFailure() throws Exception {
        // Register broker 1
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Elect broker 0 as controller
        controller.startup();
        
        // Wait for controller to discover both brokers
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 2, "Waiting for controller to discover both brokers");
        
        // Verify both brokers are registered
        assertEquals(Set.of(0, 1), controller.getCurrentLiveBrokerIds());
        
        // Simulate broker 1 failure
        zkClient2.close();
        
        // Wait for broker 1 failure to be detected
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 1, "Waiting for broker 1 failure to be detected");
        
        // Verify broker 1 was removed
        assertEquals(Set.of(0), controller.getCurrentLiveBrokerIds());
        
        // Broker 1 rejoins
        zkClient2 = new ZookeeperClient(new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient2.registerSelf();
        
        // Wait for broker 1 rejoin to be detected
        TestUtils.waitUntilTrue(() -> controller.getCurrentLiveBrokerIds().size() == 2, "Waiting for broker 1 rejoin to be detected");
        
        // Verify broker 1 was detected again
        Set<Integer> liveBrokers = controller.getCurrentLiveBrokerIds();
        assertEquals(2, liveBrokers.size(), "Should have 2 brokers after rejoin");
        assertTrue(liveBrokers.contains(0));
        assertTrue(liveBrokers.contains(1));
    }

    @Test
    public void testListenerHandlesEmptyBrokerList() throws Exception {
        // Create listener
        BrokerChangeListener listener = new BrokerChangeListener(controller);
        
        // Simulate empty broker list
        listener.handleChildChange("/brokers/ids", List.of());
        
        // This test mainly verifies no exceptions are thrown
    }

    @Test
    public void testControllerNotifiesOnlyWhenElected() throws Exception {
        // Create broker 1 as controller
        Config config1 = new Config(
            1, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        );
        zkClient2 = new ZookeeperClient(config1);
        zkClient2.registerSelf();
        
        Server server1 = Server.create(config1);
        BrokerNetworkHandler networkHandler1 = new BrokerNetworkHandler(1, config1.getHostName(), config1.getPort(), server1.getKafkaApis());
        
        ZkController controller1 = new ZkController(zkClient2, 1, networkHandler1);
        controller1.startup();
        
        // Wait for broker 1 to be elected as controller
        TestUtils.waitUntilTrue(() -> controller1.getCurrentLeaderId() == 1, "Waiting for broker 1 to be elected controller");
        
        // Broker 1 should be controller
        assertEquals(1, controller1.getCurrentLeaderId());
        
        // Now start broker 0 (not controller)
        controller.startup();
        
        // Wait for broker 0 to recognize broker 1 as controller
        TestUtils.waitUntilTrue(() -> controller.getCurrentLeaderId() == 1, "Waiting for broker 0 to recognize broker 1 as controller");
        
        // Broker 0 should recognize broker 1 as controller
        assertEquals(1, controller.getCurrentLeaderId());
        
        // Register broker 2
        zkClient3 = new ZookeeperClient(new Config(
            2, 
            new Networks().hostname(), 
            TestUtils.choosePort(), 
            zkConnectAddress,
            Collections.singletonList(TestUtils.tempDir().getAbsolutePath())
        ));
        zkClient3.registerSelf();
        
        // Wait for controller to discover broker 2
        TestUtils.waitUntilTrue(() -> controller1.getCurrentLiveBrokerIds().size() == 3, "Waiting for controller to discover broker 2");
        
        // Only controller (broker 1) should have updated live brokers
        assertEquals(3, controller1.getCurrentLiveBrokerIds().size());
        
        // Cleanup
        controller1.shutdown();
    }
}

