## Section 04 – Kafka Mini Exercises

Before each exercise, run it inside the module directory with Gradle (e.g. `./gradlew :section04-kafka:module1:test`).

### Exercise 1: Sequential Log Append (module1)
- **File:** `module1/src/main/java/com/workshop/log/Log.java`
- **TODO:** Complete `writeToFile(...)` inside `Log.append`.
- **Test:** `./gradlew :section04-kafka:module1:test`
- **Goal:** Write a key/value record using the length‑prefixed wire format, update the offset -> file position index, and verify `LogTest` / `ProducerConsumerTest` pass.

### Exercise 2: Broker Registration in ZooKeeper (module2)
- **File:** `module2/src/main/java/com/workshop/zookeeper/ZookeeperClient.java`
- **TODO:** Implement the body of `registerBroker(...)` (or whichever method you stubbed). Usually that means creating the `/brokers/ids/{id}` node with serialized `BrokerMetadata`.
- **Test:** `./gradlew :section04-kafka:module2:test --tests com.workshop.zookeeper.BrokerRegistrationTest`
- **Goal:** Ensure brokers register in ZooKeeper so tests that rely on registration succeed.

### Exercise 3: Controller Topic Handling (module3)
- **File:** `module3/src/main/java/com/workshop/controller/ZkController.java`
- **TODO:** Fill in the new comment block (e.g. elect leaders inside `handleNewTopic`).
- **Test:** `./gradlew :section04-kafka:module3:test --tests com.workshop.controller.ZkControllerTest`
- **Goal:** After implementing the snippet, leader election/unit tests should pass.

### Optional Tryout (module4)
- **File:** `module4/src/test/java/com/workshop/integration/ProducerConsumerTest.java`
- **Task:** Change the topic name, increase the number of partitions, and (optionally) spin up more brokers/replicas to see how replication settings affect end-to-end behavior.
- **Test:** `./gradlew :section04-kafka:module4:test --tests com.workshop.integration.ProducerConsumerTest`

Happy hacking!