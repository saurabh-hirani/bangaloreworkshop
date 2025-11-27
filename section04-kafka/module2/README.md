# Module 2: Broker Abstraction & ZooKeeper Integration

This module builds on Module 1 by introducing:
1. A `Broker` abstraction that provides a cleaner API
2. **ZooKeeper integration for broker registration and discovery**

## Key Concepts

### Broker
The `Broker` class wraps the `Server` and provides:
- High-level API for starting/stopping the broker
- **ZooKeeper integration for cluster membership**
- Convenient methods for creating topics and partitions
- Encapsulation of server and log management
- Clear separation between broker-level operations and low-level server details

### ZooKeeper Integration
ZooKeeper acts as the coordination service for the broker cluster:
- **Broker Registration**: Each broker registers itself as an ephemeral node at `/brokers/ids/{brokerId}`
- **Automatic Discovery**: Other brokers can discover each other via ZooKeeper
- **Failure Detection**: Ephemeral nodes are automatically removed when a broker crashes or disconnects
- **Session Management**: Brokers automatically re-register when ZooKeeper sessions expire

### Architecture

```
Broker (High-level API)
  ├── ZookeeperClient (Cluster Membership)
  │    └── Ephemeral Node: /brokers/ids/{brokerId}
  └── Server (Networking + Request Handling)
       └── BrokerNetworkHandler (TCP Server)
       └── SimpleKafkaApi (Request Processing)
            └── Partition (Partition Management)
                 └── Log (Append-only Storage)
```

## Key Packages

- `com.workshop.broker/` – **NEW**: Broker abstraction
- `com.workshop.zookeeper/` – **NEW**: ZooKeeper client and broker metadata
- `com.workshop.api/` – Requests, responses, and `SimpleKafkaApi`
- `com.workshop.partition/` – `Partition` wrapper over the log
- `com.workshop.log/` – Append-only `Log` (binary format)
- `com.workshop.client/` – `SimpleProducer`, `SimpleConsumer`
- `com.workshop.server/` – `Server`, `BrokerNetworkHandler`
- `com.workshop.network/` – Wire envelope and socket I/O

## What's New in Module 2?

1. **Broker Abstraction**: The `Broker` class provides a cleaner entry point
2. **ZooKeeper Integration**: Brokers register with ZooKeeper for cluster membership
3. **Ephemeral Nodes**: Automatic failure detection via ZooKeeper ephemeral nodes
4. **Broker Discovery**: Query all registered brokers from ZooKeeper
5. **Topic Creation**: Convenient `createTopic()` method to create multiple partitions
6. **Better Encapsulation**: Internal details are hidden behind the Broker API

## Build & Test

- Run all tests:
  ```bash
  ./gradlew :module2:test -i
  ```
- Run a single test class:
  ```bash
  ./gradlew :module2:test --tests com.workshop.broker.BrokerTest -i
  ```

## Usage Example

```java
// Create broker configuration (note: now requires ZooKeeper connect string)
Config config = new Config(
    1,                          // broker ID
    "localhost",                // host
    9092,                       // port
    "localhost:2181",           // ZooKeeper connect string
    List.of("/tmp/kafka-logs")  // log directories
);

// Create and start broker
Broker broker = new Broker(config);
broker.startup();  // Registers with ZooKeeper and starts accepting requests

// Create a topic with 3 partitions
broker.createTopic("my-topic", 3);

// Query registered brokers from ZooKeeper
Set<BrokerMetadata> allBrokers = broker.getZkClient().getAllBrokers();
System.out.println("Registered brokers: " + allBrokers);

// Produce and consume messages
InetAddressAndPort brokerAddress = InetAddressAndPort.create("localhost", 9092);
SimpleProducer producer = new SimpleProducer(brokerAddress);
long offset = producer.produce("my-topic", 0, "key1", "message1");

SimpleConsumer consumer = new SimpleConsumer(brokerAddress);
Map<String, String> messages = consumer.consume("my-topic", 0, 1);

// Shutdown (automatically deregisters from ZooKeeper)
broker.shutdown();
```

## ZooKeeper Data Model

Module 2 uses the following ZooKeeper structure:

```
/brokers/ids/{brokerId}  (ephemeral)
  → Contains: {"id": 1, "host": "localhost", "port": 9092}
```

**Key Points:**
- Ephemeral nodes are automatically deleted when broker disconnects
- Other brokers discover each other by reading `/brokers/ids/*`
- Session expiry triggers automatic re-registration

## Workshop Assignments

### Assignment 1: Topic Metadata in ZooKeeper
Store topic metadata in ZooKeeper when topics are created.

**Skeleton methods provided:**
- `ZookeeperClient.setPartitionInfoForTopic()` - Store topic metadata (needs implementation)
- `ZookeeperClient.getPartitionInfoForTopic()` - Retrieve topic metadata (needs implementation)
- `ZookeeperClient.getAllTopics()` - List all topics (needs implementation)
- `Broker.storeTopicMetadataInZooKeeper()` - Called when creating topics (needs implementation)
- `PartitionInfo` class - Holds partition assignment data

**Tasks:**
1. Implement the skeleton methods in `ZookeeperClient` (see code comments for reference)
2. Implement `Broker.storeTopicMetadataInZooKeeper()` 
3. Uncomment the call to `storeTopicMetadataInZooKeeper()` in `Broker.createTopic()`
4. Write tests to verify topic metadata persistence

**Reference Code:**
All skeleton methods include commented reference code from `/Users/unmeshjoshi/work/distrib-broker-java`

**Expected ZooKeeper Structure:**
```
/brokers/topics/{topicName}  (persistent)
  → [{"partitionId": 0, "brokerIds": [1]}, 
     {"partitionId": 1, "brokerIds": [1]}, 
     {"partitionId": 2, "brokerIds": [1]}]
```

**Hints:**
- Store topic metadata as JSON array of `PartitionInfo` objects
- Use persistent nodes (not ephemeral) for topic metadata
- Topic metadata should survive broker restarts
- For Module 2, each partition is assigned to this broker only (no replication yet)

### Assignment 2: Broker Health Monitoring
Implement a method to check which brokers are alive.

**Tasks:**
1. Add `getAllAliveBrokers()` method to Broker class
2. Query ZooKeeper for all registered broker IDs
3. Return a list of `BrokerMetadata` objects
4. Write tests that start/stop brokers and verify the alive broker list
