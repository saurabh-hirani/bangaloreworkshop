package com.workshop.controller;

import com.workshop.common.Config;
import com.workshop.common.Networks;
import com.workshop.common.TestUtils;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.server.BrokerNetworkHandler;
import com.workshop.zookeeper.BrokerMetadata;
import com.workshop.zookeeper.ZookeeperClient;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ZooKeeper-based controller election.
 * 
 * These tests verify that:
 * 1. A single broker can become controller
 * 2. Only one broker becomes controller in a multi-broker setup
 * 3. Controller re-election works when controller fails
 */
public class ZkControllerTest extends ZookeeperTestHarness {

    /**
     * Test that a single broker successfully becomes the controller.
     * 
     * This verifies the basic election mechanism:
     * - Broker creates /controller ephemeral node
     * - Broker recognizes itself as controller
     * - Controller ID is correctly set
     */
    @Test
    public void singleNodeBecomesController() {
        // Register broker in ZooKeeper
        BrokerMetadata broker = new BrokerMetadata(
            config.getBrokerId(), 
            config.getHostName(), 
            config.getPort()
        );
        zookeeperClient.registerBroker(broker);

        // Create stub network handler (no actual network needed for election)
        BrokerNetworkHandler networkHandler = new StubBrokerNetworkHandler(config);
        
        // Create controller and trigger election
        ZkController zkController = new ZkController(
            zookeeperClient, 
            config.getBrokerId(), 
            networkHandler
        );
        
        zkController.elect();

        // Verify this broker is the controller
        assertEquals(config.getBrokerId(), zkController.getCurrentLeaderId(), 
                    "Broker should elect itself as controller");
    }

    /**
     * Test that when multiple brokers attempt election, only ONE becomes controller.
     * 
     * This is critical for preventing split-brain scenarios.
     * All brokers should agree on who the controller is.
     */
    @Test
    public void forMultipleNodesOnlyOneBecomesController() {
        // Register broker in ZooKeeper (simulating broker startup)
        BrokerMetadata broker = new BrokerMetadata(
            config.getBrokerId(), 
            config.getHostName(), 
            config.getPort()
        );
        zookeeperClient.registerBroker(broker);

        // Create stub network handlers
        BrokerNetworkHandler networkHandler1 = new StubBrokerNetworkHandler(config);
        BrokerNetworkHandler networkHandler2 = new StubBrokerNetworkHandler(config);
        BrokerNetworkHandler networkHandler3 = new StubBrokerNetworkHandler(config);

        // Create 3 controllers (representing 3 brokers)
        ZkController zkController1 = new ZkController(zookeeperClient, 1, networkHandler1);
        ZkController zkController2 = new ZkController(zookeeperClient, 2, networkHandler2);
        ZkController zkController3 = new ZkController(zookeeperClient, 3, networkHandler3);

        // All attempt to become controller
        zkController1.elect();
        zkController2.elect();
        zkController3.elect();

        // Verify only broker 1 (first to attempt) is controller
        assertEquals(1, zkController1.getCurrentLeaderId(), 
                    "Controller 1 should recognize broker 1 as controller");
        assertEquals(1, zkController2.getCurrentLeaderId(), 
                    "Controller 2 should recognize broker 1 as controller");
        assertEquals(1, zkController3.getCurrentLeaderId(), 
                    "Controller 3 should recognize broker 1 as controller");
        
        // Verify all controllers agree on the same leader
        int controllerId = zkController1.getCurrentLeaderId();
        assertEquals(controllerId, zkController2.getCurrentLeaderId());
        assertEquals(controllerId, zkController3.getCurrentLeaderId());
    }

    /**
     * Test controller re-election after the current controller fails.
     * 
     * When the controller crashes:
     * 1. Its ephemeral /controller node is deleted
     * 2. Other brokers are notified
     * 3. They attempt re-election
     * 4. A new controller is elected
     */
    @Test
    public void controllerReElectionOnFailure() throws InterruptedException {
        // Setup: Create 3 broker configurations
        Config config1 = new Config(1, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   List.of(TestUtils.tempDir().getAbsolutePath()));
        Config config2 = new Config(2, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   List.of(TestUtils.tempDir().getAbsolutePath()));
        Config config3 = new Config(3, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   List.of(TestUtils.tempDir().getAbsolutePath()));

        // Create ZooKeeper clients for each broker
        ZookeeperClient zkClient1 = new ZookeeperClient(config1);
        ZookeeperClient zkClient2 = new ZookeeperClient(config2);
        ZookeeperClient zkClient3 = new ZookeeperClient(config3);

        // Register all brokers
        zkClient1.registerBroker(new BrokerMetadata(config1.getBrokerId(), 
                                                     config1.getHostName(), 
                                                     config1.getPort()));
        zkClient2.registerBroker(new BrokerMetadata(config2.getBrokerId(), 
                                                     config2.getHostName(), 
                                                     config2.getPort()));
        zkClient3.registerBroker(new BrokerMetadata(config3.getBrokerId(), 
                                                     config3.getHostName(), 
                                                     config3.getPort()));

        // Create controllers
        ZkController controller1 = new ZkController(zkClient1, 1, 
                                                   new StubBrokerNetworkHandler(config1));
        ZkController controller2 = new ZkController(zkClient2, 2, 
                                                   new StubBrokerNetworkHandler(config2));
        ZkController controller3 = new ZkController(zkClient3, 3, 
                                                   new StubBrokerNetworkHandler(config3));

        // Start all controllers (this subscribes to changes and attempts election)
        controller1.startup();
        controller2.startup();
        controller3.startup();

        // Broker 1 should be controller
        assertEquals(1, controller1.getCurrentLeaderId());
        assertEquals(1, controller2.getCurrentLeaderId());
        assertEquals(1, controller3.getCurrentLeaderId());

        // Simulate controller failure by closing its ZooKeeper connection
        // This will delete the ephemeral /controller node
        zkClient1.close();

        // Wait for re-election to occur
        // The deletion notification triggers elect() in remaining brokers
        TestUtils.waitUntilTrue(
            () -> controller2.getCurrentLeaderId() != -1 && 
                  controller2.getCurrentLeaderId() != 1,
            "Waiting for new controller election",
            5000,
            100
        );

        // Verify new controller was elected (should be broker 2, next to attempt)
        int newControllerId = controller2.getCurrentLeaderId();
        assertTrue(newControllerId == 2 || newControllerId == 3, 
                  "New controller should be broker 2 or 3");
        assertEquals(newControllerId, controller3.getCurrentLeaderId(), 
                    "Both remaining brokers should agree on new controller");

        // Cleanup
        zkClient2.close();
        zkClient3.close();
    }

    /**
     * Test that controller discovers all live brokers on becoming leader.
     */
    @Test
    public void controllerDiscoversLiveBrokersOnElection() {
        // Setup: Register multiple brokers in ZooKeeper
        Config config1 = new Config(1, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   Collections.singletonList(TestUtils.tempDir().getAbsolutePath()));
        Config config2 = new Config(2, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   Collections.singletonList(TestUtils.tempDir().getAbsolutePath()));
        Config config3 = new Config(3, new Networks().hostname(), 
                                   TestUtils.choosePort(), zkConnectAddress,
                                   Collections.singletonList(TestUtils.tempDir().getAbsolutePath()));

        ZookeeperClient zkClient = new ZookeeperClient(config1);
        
        // Register 3 brokers
        zkClient.registerBroker(new BrokerMetadata(1, config1.getHostName(), config1.getPort()));
        zkClient.registerBroker(new BrokerMetadata(2, config2.getHostName(), config2.getPort()));
        zkClient.registerBroker(new BrokerMetadata(3, config3.getHostName(), config3.getPort()));

        // Create controller for broker 1
        ZkController controller = new ZkController(
            zkClient, 
            1, 
            new StubBrokerNetworkHandler(config1)
        );

        // Trigger election (which calls onBecomingLeader)
        controller.startup();

        // Verify controller discovered all brokers
        assertEquals(3, controller.getLiveBrokers().size(), 
                    "Controller should discover all 3 live brokers");

        // Cleanup
        zkClient.close();
    }

    /**
     * Stub network handler for testing.
     * We don't need actual network functionality for election tests.
     */
    private static class StubBrokerNetworkHandler extends BrokerNetworkHandler {
        public StubBrokerNetworkHandler(Config config) {
            super(config.getBrokerId(), config.getHostName(), 
                  config.getPort(), null);
        }

        @Override
        public void startup() {
            // No-op for testing
        }

        @Override
        public void shutdown() {
            // No-op for testing
        }
    }
}

