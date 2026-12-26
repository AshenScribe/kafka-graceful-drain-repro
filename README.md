# kafka-graceful-drain-repro

Minimal reproduction repository demonstrating two graceful-shutdown gaps in Apache Kafka 4.x (`4.4.0` / `trunk` `521d14c6b3`):

1. **In-flight request/response aborts (`RollingRestartAbortRepro`):**
   `BrokerServer#shutdown()` calls `socketServer.stopProcessingRequests()` **before** `dataPlaneRequestHandlerPool.shutdown()`, immediately stopping `Processor` threads and closing open client channels with `CloseMode.DISCARD_NO_NOTIFY` (`SocketServer.scala#L237`, `BrokerServer.scala#L878-L883`).
2. **KIP-392 Follower-Fetch & `leastLoadedNode()` blind spot (`FollowerFetchDrainRepro`):**
   `BrokerLifecycleManager.beginControlledShutdown()` only moves partition leadership. Rack-local consumers fetching from a follower replica (and `NetworkClient#leastLoadedNode()` callers) receive no in-band drain signal and stay pinned to the shutting-down broker until the socket abruptly disconnects.

## Prerequisites
- Java 21
- Docker & Docker Compose
- Gradle (or `./gradlew`)

## Run All Scenarios
```bash
./run-repro.sh