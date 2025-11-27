package com.workshop.common;

import com.workshop.broker.Broker;
import com.workshop.zookeeper.ZookeeperClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.util.Collections;

/**
 * Test harness that provides an embedded ZooKeeper instance for tests.
 * Extend this class to get automatic ZooKeeper setup/teardown.
 */
public class ZookeeperTestHarness {
    public static final String zkConnectAddress = 
            "127.0.0.1:" + TestUtils.choosePort();
    
    protected final int zkConnectionTimeout = 10000;
    protected final int zkSessionTimeout = 15000;

    protected EmbeddedZookeeper zookeeper;
    protected ZookeeperClient zookeeperClient;
    protected Config config;

    @BeforeEach
    public void setUp() throws Exception {
        zookeeper = new EmbeddedZookeeper(zkConnectAddress);
        config = testConfig();
        zookeeperClient = new ZookeeperClient(config);
    }

    @AfterEach
    public void tearDown() {
        if (zookeeperClient != null) {
            zookeeperClient.close();
        }
        if (zookeeper != null) {
            zookeeper.shutdown();
        }
    }

    protected Config testConfig() {
        return new Config(1, new Networks().hostname(),
                TestUtils.choosePort(), zkConnectAddress,
                Collections.singletonList(TestUtils.tempDir().getAbsolutePath()));
    }

    protected static Broker newBroker(int brokerId, String zkConnect) {
        Config config = new Config(brokerId, new Networks().hostname(),
                TestUtils.choosePort(), zkConnect,
                Collections.singletonList(TestUtils.tempDir().getAbsolutePath()));
        Broker broker = new Broker(config);
        return broker;
    }
}

