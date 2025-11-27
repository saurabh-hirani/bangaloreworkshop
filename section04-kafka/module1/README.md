# Module 1

Minimal log with a TCP request/response API.

- Key packages:
  - `com.workshop.api/` – requests, responses, and `SimpleKafkaApi`
  - `com.workshop.partition/` – `Partition` wrapper over the log
  - `com.workshop.log/` – append-only `Log` (binary format)
  - `com.workshop.client/` – `SimpleProducer`, `SimpleConsumer`
  - `com.workshop.server/` – `Server`, `BrokerNetworkHandler`
  - `com.workshop.network/` – wire envelope and socket I/O

## Build & Test

- Run all tests:
  ```bash
  ./gradlew :module1:test -i
  ```
- Run a single test class:
  ```bash
  ./gradlew :module1:test --tests com.workshop.integration.ProducerConsumerTest -i
  ```

## Assignment
- Complete append method in Log class. All the tests should pass.

## Assignment (Optional)

Implement batch produce to send multiple `Message` items in a single request.

- Add new request/response DTOs in `com.workshop.api`.
- Add a new request key in `com.workshop.network.RequestKeys`.
- Implement server handler in `SimpleKafkaApi` and client method in `SimpleProducer`.
- Verify with your own tests (e.g., offsets returned for each message, and messages can be consumed).
