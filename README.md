## Workshop Setup & Verification

Before diving into the labs, make sure the base toolchain and container runtime are working locally. Run through the checklist below on every workstation.

### Prerequisites

- **JDK 21** (Gradle builds run against Java 21)
- **Go 1.23** (required for the GoKube exercises)
- **Docker Engine** plus a local runtime (Colima, Rancher Desktop, Docker Desktop, etc.)
- **Workshop container image** (pulled ahead of time):
  ```bash
  docker pull unmeshjoshi/distrib-patterns:distrib-patterns-workshop
  docker tag unmeshjoshi/distrib-patterns:distrib-patterns-workshop perf-lab
  ```

### Environment Verification

1. **Kafka Gradle test** – proves Java/Gradle are wired up:
   ```bash
   ./gradlew :section04-kafka:module2:test --tests com.workshop.broker.BrokerTest
   ```

2. **GoKube pod-status test** – validates Go, Docker, and the kubelet tests:
   ```bash
   cd section05-kubernetes/gokube
   go test ./pkg/kubelet -run PodStatus
   ```

If both checks pass, the workstation is ready for the rest of the workshop content.

