#!/usr/bin/env bash
set -euo pipefail

echo "Starting 3-broker Apache Kafka 4.4.0 KRaft cluster"
docker compose down -v >/dev/null 2>&1 || true
docker compose up -d

echo "Running Scenario 1 (retries=0: raw aborted in-flight requests)"
./gradlew run -PmainClass=repro.RollingRestartAbortRepro --args="0"

echo "Restarting kafka-2"
docker compose up -d kafka-2
sleep 8

echo "Running Scenario 1 (retries=default: real-world tail latency spike)"
./gradlew run -PmainClass=repro.RollingRestartAbortRepro --args="2147483647"

echo "Restarting kafka-2"
docker compose up -d kafka-2
sleep 8

echo "Running Scenario 2 (KIP-392 follower-fetching consumer blind spot)"
./gradlew run -PmainClass=repro.FollowerFetchDrainRepro

echo "Cleaning up"
docker compose down -v