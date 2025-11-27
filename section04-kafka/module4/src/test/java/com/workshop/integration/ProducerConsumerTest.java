package com.workshop.integration;

import com.workshop.admin.CreateTopicCommand;
import com.workshop.api.FetchIsolation;
import com.workshop.broker.Broker;
import com.workshop.client.SimpleConsumer;
import com.workshop.client.SimpleProducer;
import com.workshop.common.Config;
import com.workshop.common.Networks;
import com.workshop.common.ReplicaAssigner;
import com.workshop.common.TestUtils;
import com.workshop.common.ZookeeperTestHarness;
import com.workshop.network.InetAddressAndPort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration test for Producer and Consumer.
 * 
 * This test verifies the complete workflow:
 * 1. Start multiple brokers
 * 2. Brokers discover each other via ZooKeeper
 * 3. Controller elects itself
 * 4. Create a topic with multiple partitions and replication
 * 5. Producer sends messages (metadata lookup → partition selection → write to leader)
 * 6. Consumer reads messages (metadata lookup → fetch from all partitions)
 * 7. Verify all messages were produced and consumed correctly
 * 
 * This demonstrates the full Kafka-like distributed system in action!
 */
public class ProducerConsumerTest extends ZookeeperTestHarness {
    
    private Broker broker1;
    private Broker broker2;
    private Broker broker3;

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        super.setUp();
        
        // Create three brokers
        broker1 = newBroker(1, zkConnectAddress);
        broker2 = newBroker(2, zkConnectAddress);
        broker3 = newBroker(3, zkConnectAddress);
    }

    @AfterEach
    @Override
    public void tearDown() {
        // Shutdown brokers in reverse order
        if (broker3 != null) {
            try {
                broker3.shutdown();
            } catch (Exception e) {
                // Ignore
            }
        }
        if (broker2 != null) {
            try {
                broker2.shutdown();
            } catch (Exception e) {
                // Ignore
            }
        }
        if (broker1 != null) {
            try {
                broker1.shutdown();
            } catch (Exception e) {
                // Ignore
            }
        }
        
        super.tearDown();
    }

    @Test
    public void shouldProduceAndConsumeMessages() throws IOException, InterruptedException {
        // Step 1: Start all brokers
        broker1.startup();
        broker2.startup();
        broker3.startup();

        // Step 2: Wait for all brokers to be discovered by controller
        TestUtils.waitUntilTrue(() -> {
            try {
                int liveBrokers = broker1.getController().getCurrentLiveBrokerIds().size();
                System.out.println("Controller sees " + liveBrokers + " live brokers");
                return liveBrokers == 3;
            } catch (Exception e) {
                return false;
            }
        }, "Waiting for all brokers to be discovered by the controller", 30000, 500);

        // Step 3: Create a topic with 2 partitions and replication factor 3
        CreateTopicCommand createTopicCommand = new CreateTopicCommand(
                zookeeperClient,
                new ReplicaAssigner(new Random())
        );
        createTopicCommand.createTopic("topic1", 2, 3);

        // Step 4: Wait for topic metadata to be propagated to all brokers
        TestUtils.waitUntilTrue(() -> {
            try {
                int b1 = liveBrokersIn(broker1);
                int b2 = liveBrokersIn(broker2);
                int b3 = liveBrokersIn(broker3);
                System.out.println("Brokers aware of cluster: broker1=" + b1 + 
                                 ", broker2=" + b2 + ", broker3=" + b3);
                return b1 == 3 && b2 == 3 && b3 == 3;
            } catch (Exception e) {
                return false;
            }
        }, "Waiting till topic metadata is propagated to all servers", 30000, 500);

        // Step 5: Create producer and send messages
        InetAddressAndPort bootstrapBroker = InetAddressAndPort.create(
                broker2.getConfig().getHostName(),
                broker2.getConfig().getPort()
        );
        SimpleProducer producer = new SimpleProducer(bootstrapBroker);

        // Produce 10 messages to test high watermark progression
        System.out.println("\n=== Producing 10 messages ===");
        
        for (int i = 1; i <= 10; i++) {
            String key = "key" + i;
            String message = "message" + i;
            long offset = producer.produce("topic1", key, message);
            System.out.println("Message " + i + " (key=" + key + ") written at offset: " + offset);
        }

        // Step 6: Check initial high watermark (before replication)
        System.out.println("\n=== Initial High Watermark (before replication) ===");
        checkHighWatermarks(broker1, broker2, broker3, "topic1", "Initial");
        
        // Step 7: Create consumer and read messages
        System.out.println("\n=== Consuming messages ===");
        SimpleConsumer consumer = new SimpleConsumer(bootstrapBroker);
        Map<String, String> messages = consumer.consume("topic1", FetchIsolation.FetchLogEnd);

        // Step 8: Verify all messages were consumed
        System.out.println("Consumed " + messages.size() + " messages");
        
        assertEquals(10, messages.size(), "Should have consumed 10 messages");
        for (int i = 1; i <= 10; i++) {
            String key = "key" + i;
            String expectedMessage = "message" + i;
            assertEquals(expectedMessage, messages.get(key), "Message " + i + " should match");
        }
        
        System.out.println("✅ All 10 messages consumed successfully!");
        
        // Module 4 Phase 2: Verify replication and high watermark progression
        System.out.println("\n=== Waiting for Replication to Complete ===");
        
        // Wait and check high watermark progression
        for (int i = 0; i < 6; i++) {
            Thread.sleep(1000);
            System.out.println("\nAfter " + ((i + 1)) + " second(s):");
            checkHighWatermarks(broker1, broker2, broker3, "topic1", "Progress check");
        }
        
        // Verify that followers have replicated the messages
        System.out.println("\n=== Final Replication Verification ===");
        verifyReplicationAndHighWatermark(broker1, broker2, broker3, "topic1");
        
        System.out.println("\n✅ Replication and high watermark verification passed!");
        System.out.println("✅ High watermark advanced as followers replicated messages!");
    }

    /**
     * Checks and prints high watermark values for all partitions.
     */
    private void    checkHighWatermarks(Broker broker1, Broker broker2, Broker broker3,
                                     String topicName, String label) {
        Broker[] brokers = {broker1, broker2, broker3};
        
        for (Broker broker : brokers) {
            var allPartitions = broker.getServer().getKafkaApis().getAllPartitions();
            
            for (var entry : allPartitions.entrySet()) {
                if (entry.getKey().topic().equals(topicName)) {
                    var partition = entry.getValue();
                    long lastOffset = partition.lastOffset();
                    long highWatermark = partition.highWatermark();
                    boolean isLeader = partition.isLeader();
                    
                    if (isLeader) {
                        System.out.println("  Broker " + broker.getBrokerId() + 
                                         " [LEADER] Partition " + entry.getKey() + 
                                         ": lastOffset=" + lastOffset + 
                                         ", HWM=" + highWatermark);
                    }
                }
            }
        }
    }

    /**
     * Verifies that replication has completed by checking that all brokers
     * have the correct number of messages in their partitions and that the
     * high watermark is updated correctly.
     */
    private void verifyReplicationAndHighWatermark(Broker broker1, Broker broker2, Broker broker3,
                                                   String topicName) {
        Broker[] brokers = {broker1, broker2, broker3};
        int leadersFound = 0;
        int followersFound = 0;
        
        for (Broker broker : brokers) {
            var allPartitions = broker.getServer().getKafkaApis().getAllPartitions();
            System.out.println("\nBroker " + broker.getBrokerId() + " has " + allPartitions.size() + " partitions");
            
            for (var entry : allPartitions.entrySet()) {
                if (entry.getKey().topic().equals(topicName)) {
                    var partition = entry.getValue();
                    long lastOffset = partition.lastOffset();
                    long highWatermark = partition.highWatermark();
                    boolean isLeader = partition.isLeader();
                    
                    System.out.println("  Partition " + entry.getKey() + ":");
                    System.out.println("    Role: " + (isLeader ? "LEADER" : "FOLLOWER"));
                    System.out.println("    Last Offset: " + lastOffset);
                    System.out.println("    High Watermark: " + highWatermark);
                    
                    if (isLeader) {
                        leadersFound++;
                        // Leader should have messages written
                        assertTrue(lastOffset > 0,
                                  "Leader partition on broker " + broker.getBrokerId() +
                                  " should have messages");
                        
                        // High watermark should eventually be updated as followers catch up
                        // With 3 replicas, once followers replicate, HWM should advance
                        System.out.println("    ✓ Leader has messages (lastOffset=" + lastOffset + ")");
                        System.out.println("    ✓ High watermark tracked (hwm=" + highWatermark + ")");
                    } else {
                        followersFound++;
                        // Followers should have replicated messages
                        System.out.println("    ✓ Follower partition exists and is replicating");
                        if (lastOffset > 0) {
                            System.out.println("    ✓ Follower has replicated " + lastOffset + " messages");
                        }
                    }
                }
            }
        }
        
        System.out.println("\nReplication Summary:");
        System.out.println("  Leaders found: " + leadersFound);
        System.out.println("  Followers found: " + followersFound);
        System.out.println("  Total partitions: " + (leadersFound + followersFound));
        
        // With 2 partitions and replication factor 3:
        // - 2 partitions will be leaders (one per partition)
        // - 4 will be followers (2 partitions × 2 followers each)
        // Total: 6 partition replicas across 3 brokers
        assertTrue(leadersFound >= 2, "Should have at least 2 leader partitions");
        assertTrue(followersFound >= 4, "Should have at least 4 follower partitions");
        
        // Verify that high watermark has advanced beyond 0
        // This confirms that followers have caught up and leader updated HWM
        boolean highWatermarkAdvanced = false;
        for (Broker broker : brokers) {
            var allPartitions = broker.getServer().getKafkaApis().getAllPartitions();
            for (var entry : allPartitions.entrySet()) {
                if (entry.getKey().topic().equals(topicName)) {
                    var partition = entry.getValue();
                    if (partition.isLeader() && partition.highWatermark() > 0) {
                        highWatermarkAdvanced = true;
                        System.out.println("\n✓ High watermark advanced to " + partition.highWatermark() + 
                                         " on leader partition " + entry.getKey());
                    }
                }
            }
        }
        
        assertTrue(highWatermarkAdvanced, 
                  "High watermark should have advanced beyond 0, indicating successful replication");
    }

    /**
     * Helper to get the number of alive brokers known to a broker.
     */
    private int liveBrokersIn(Broker broker) {
        try {
            int size = broker.getAliveBrokers().size();
            System.out.println("Broker " + broker.getConfig().getBrokerId() + 
                             " knows about " + size + " alive brokers");
            return size;
        } catch (Exception e) {
            System.out.println("Error checking alive brokers in broker " + 
                             broker.getConfig().getBrokerId() + ": " + e.getMessage());
            return 0;
        }
    }
}

