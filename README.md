# Learn Apache Kafka with Python

This guide takes you from Kafka fundamentals to a small, reliable event-driven
application. Plan on about **six weeks at 4–6 hours per week**; go faster or
slower as needed. The visual roadmap is in [roadmap.svg](roadmap.svg), and you
can regenerate it with [roadmap.py](roadmap.py).

![Visual roadmap for learning Kafka with Python](roadmap.svg)

Open the [interactive Docker-to-partitions diagram](kafka-docker-animation.html)
to step through the local two-broker setup. The next diagram layer can add
producers and consumers.

## What you'll need

- Python 3.10 or newer and basic Python (functions, exceptions, virtual
  environments).
- A terminal and Docker, or access to a Kafka cluster you are allowed to use.
- Basic command-line comfort. SQL and distributed-systems experience are
  helpful, but not required.

Use the [Apache Kafka documentation](https://kafka.apache.org/documentation/)
as your reference and its [quickstart](https://kafka.apache.org/quickstart/)
to run a local broker. The quickstart's configuration can change between Kafka
releases, so follow the instructions for the version you install.

## Step-by-step learning path

### 1. Get Kafka running locally (half a day)

The local setup in this workspace uses two Kafka brokers in Docker so topics
can have a replication factor of 2. The first broker also runs the KRaft
controller. These steps have already been completed here; use them to reproduce
the setup later.

1. Create and activate a virtual environment:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install confluent-kafka
   ```

   If `.venv` already exists, just activate it and install or verify the
   package as needed.
2. Verify that the client imports in this environment:

   ```bash
   python -c "from confluent_kafka import Producer, Consumer; print('Kafka client ready')"
   ```

3. Create a Docker network and persistent data volumes, then generate a shared
   cluster ID:

   ```bash
   docker network create kafka-cluster
   docker volume create kafka-node1-data
   docker volume create kafka-node2-data
   CLUSTER_ID=$(docker run --rm apache/kafka:4.1.1 \
     /opt/kafka/bin/kafka-storage.sh random-uuid)
   ```

4. Start the first broker and KRaft controller:

   ```bash
   docker run -d --name kafka-local --network kafka-cluster \
     --network-alias kafka-local -p 9092:9092 \
     -e CLUSTER_ID="$CLUSTER_ID" \
     -e KAFKA_NODE_ID=1 \
     -e KAFKA_PROCESS_ROLES=broker,controller \
     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-local:9093 \
     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
     -e KAFKA_LISTENERS=INTERNAL://:19092,PLAINTEXT://:9092,CONTROLLER://:9093 \
     -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka-local:19092,PLAINTEXT://localhost:9092 \
     -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT \
     -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
     -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
     -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
     -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
     -v kafka-node1-data:/var/lib/kafka/data \
     apache/kafka:4.1.1
   ```

5. Wait for the first broker to respond before starting the second:

   ```bash
   until docker exec kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh \
     --bootstrap-server kafka-local:19092 >/dev/null 2>&1; do sleep 2; done
   ```

6. Start the second broker. Its internal listener is for broker replication;
   port `9094` is for clients on your Mac:

   ```bash
   docker run -d --name kafka-broker-2 --network kafka-cluster \
     --network-alias kafka-broker-2 -p 9094:9094 \
     -e CLUSTER_ID="$CLUSTER_ID" \
     -e KAFKA_NODE_ID=2 \
     -e KAFKA_PROCESS_ROLES=broker \
     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-local:9093 \
     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
     -e KAFKA_LISTENERS=INTERNAL://:19094,PLAINTEXT://:9094 \
     -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka-broker-2:19094,PLAINTEXT://localhost:9094 \
     -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT \
     -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
     -v kafka-node2-data:/var/lib/kafka/data \
     apache/kafka:4.1.1
   ```

7. Verify the broker is reachable using the Python client:

   ```bash
   python - <<'PY'
   from confluent_kafka.admin import AdminClient

   metadata = AdminClient({"bootstrap.servers": "localhost:9092"}).list_topics(timeout=5)
   print(f"Connected to cluster {metadata.cluster_id}; brokers: {sorted(metadata.brokers)}")
   PY
   ```

   Use `localhost:9092` as the bootstrap address for Python clients. For a
   later session, start the primary broker, wait for it to be ready, then start
   the second broker:

   ```bash
   docker start kafka-local
   until docker exec kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh \
     --bootstrap-server kafka-local:19092 >/dev/null 2>&1; do sleep 2; done
   docker start kafka-broker-2
   ```

   Stop the brokers when finished:

   ```bash
   docker stop kafka-broker-2 kafka-local
   ```

**Checkpoint:** Both brokers appear in metadata, and you can explain what a
broker does.

### Optional: Browse Kafka in a web UI

Kafbat UI is running locally and connected to the `local` Kafka cluster. Open
[http://localhost:8081](http://localhost:8081) in your browser to inspect
topics, partitions, and messages. Kafka itself remains at `localhost:9092`;
that port speaks Kafka's client protocol, not HTTP.

The UI runs in the `kafka-ui` Docker container. On this Mac, a small
`kafka-ui-proxy` container forwards the UI to port `8081` because Docker
Desktop's host-networked container port isn't directly reachable from the Mac.
The proxy uses the Docker bridge gateway `172.17.0.1`.

Start Kafka first using the preceding steps, then start the UI:

```bash
docker start kafka-ui
docker start kafka-ui-proxy
```

Stop them when finished:

```bash
docker stop kafka-ui-proxy kafka-ui kafka-broker-2 kafka-local
```

For a fresh setup, start Kafka first, then create the UI and its port forwarder:

```bash
docker run -d --name kafka-ui --network host \
  -e KAFKA_CLUSTERS_0_NAME=local \
  -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=localhost:9092 \
  ghcr.io/kafbat/kafka-ui:latest

docker run -d --name kafka-ui-proxy --restart unless-stopped \
  -p 8081:8080 alpine:3.22 \
  sh -c 'apk add --no-cache socat && exec socat TCP-LISTEN:8080,fork,reuseaddr TCP:172.17.0.1:8080'
```

**Checkpoint:** The UI shows the `local` cluster as online.

### 2. Learn the core model (1–2 days)

Read about these concepts before writing application code:

- **Topic:** a named stream of records.
- **Partition:** an ordered, append-only piece of a topic. Ordering is
  guaranteed within a partition, not across the whole topic.
- **Offset:** a record's position within one partition.
- **Broker:** a Kafka server that stores partitions and serves clients.
- **Producer:** a client that publishes records.
- **Consumer and consumer group:** clients that read records; within a group,
  each partition is assigned to at most one consumer at a time.
- **Replication:** copies of partitions across brokers for availability.

**Practice:** Sketch three topics for a simple shop (for example, `orders`,
`payments`, and `shipments`). Decide which events need the same key and why.

**Checkpoint:** Explain how a record's key influences partition placement and
why a consumer group can process partitions in parallel.

### 3. Use Kafka's command-line tools (half a day)

On a fresh cluster, create the `orders` topic with three partitions and two
replicas per partition. This is a one-time command. In this workspace,
`orders` already exists, so skip creation and use the describe command below.

```bash
docker exec kafka-local /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-local:19092 \
  --create --topic orders --partitions 3 --replication-factor 2
```

Describe the topic to confirm the configuration and that both replicas are in
the ISR (in-sync replica) list:

```bash
docker exec kafka-local /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-local:19092 --describe --topic orders
```

Then publish a few records and read them back. Try:

1. Produce several messages, including one with a key.
2. Consume from the beginning and inspect the records.
3. Note the partition count and replica assignments.
4. Repeat with a second consumer group and observe that it has its own offsets.

**Checkpoint:** You can create a topic and explain the difference between
reading a record and committing a consumer offset.

### 4. Write a Python producer and consumer (2–3 days)

The runnable examples are [producer.py](producer.py) and
[consumer.py](consumer.py). The producer sends a JSON `order_created` event
with the key `customer-42`; the consumer decodes it, prints it, then commits
its offset after successful processing.

1. In terminal 1, start a consumer that exits after processing one event:

   ```bash
   .venv/bin/python consumer.py --once
   ```

2. In terminal 2, send an event:

   ```bash
   .venv/bin/python producer.py
   ```

3. Confirm terminal 1 prints the same event ID, topic partition, and offset.
   The consumer uses the `orders-demo` group and reads from the earliest
   offset when that group has no committed position. To keep consuming, omit
   `--once` and stop the consumer with Ctrl+C.

This workspace's test event was delivered to `orders[2]` at offset `0` and
processed by the consumer. The interactive
[HTML flow diagram](kafka-docker-animation.html) shows that route.

#### Experiment: compare keys and consumer-group assignments

Open two terminals and start both consumers with the same group ID but
different names:

```bash
.venv/bin/python consumer.py --group-id orders-partition-experiment --name consumer-1
```

```bash
.venv/bin/python consumer.py --group-id orders-partition-experiment --name consumer-2
```

In a third terminal, send orders with different customer keys:

```bash
for key in customer-01 customer-02 customer-03 customer-04 customer-05 customer-06 \
           customer-07 customer-08 customer-09 customer-10 customer-11 customer-12; do
  .venv/bin/python producer.py --customer-id "$key"
done
```

The producer prints the selected partition. In the consumer terminals, compare
the assigned partitions and see which member processes each event. In one run,
the keys mapped as follows:

- `customer-01`, `04`, `11`, `12` → partition 2
- `customer-02`, `05`, `07`, `09`, `10` → partition 1
- `customer-03`, `06`, `08` → partition 0

That run assigned partitions 0 and 1 to `consumer-1`, and partition 2 to
`consumer-2`. Assignments can change after a rebalance; within one consumer
group, a partition is assigned to at most one consumer at a time. Stop both
consumers with Ctrl+C.

**Practice:** Reuse a key to see it return to the same partition, change the
group ID to see independent offsets, and try more consumers than partitions.

**Checkpoint:** You can produce and consume records, inspect their metadata,
and describe why the producer must be flushed before exit.

### 5. Build reliable event processing (1 week)

Study retries, consumer polling, rebalances, and idempotent processing in the
client and Kafka documentation. Extend the example to:

1. Validate required event fields and decide how malformed messages are handled.
2. Make any external side effects safe to repeat, since retries can cause
   duplicate processing.
3. Add appropriate retry/backoff behavior and tests for consumer restarts.
4. Observe consumer-group rebalances with more consumers than partitions.

Learn the difference between **at-most-once**, **at-least-once**, and
**exactly-once** guarantees. Exactly-once is a specific end-to-end design, not
a blanket promise that removes the need to reason about side effects.

**Checkpoint:** You can explain when an offset is committed and how your
application behaves after a crash.

### 6. Explore Kafka Streams and ecosystem tools (1 week)

Learn when to use a regular consumer versus a stream-processing framework.
Explore Kafka Streams concepts (stateful processing, windows, joins) and
compare them with Python-compatible options such as Faust or Apache Flink's
Python API. Check each project's current maintenance and compatibility before
choosing it.

**Practice:** Add a second topic and build a small aggregation, such as counting
orders per customer in a time window.

**Checkpoint:** You can describe where state lives and how a processing
application recovers after restart.

### 7. Finish a small end-to-end project (1–2 weeks)

Build an order pipeline: a Python producer publishes keyed JSON orders, a
consumer validates and processes them, and a separate consumer group creates
a simple summary. Include:

- A clear event schema and stable message keys.
- Topic partition and retention choices, with a reason for each.
- Explicit error handling, safe retries, and offset-commit strategy.
- Tests for valid, invalid, duplicate, and replayed records.
- Basic metrics/logging and a short runbook for starting and troubleshooting it.

**Checkpoint:** You can explain the data flow, failure behavior, and scaling
limits to another developer.

## Keep learning

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka quickstart](https://kafka.apache.org/quickstart/)
- [Confluent Python client documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)

Revisit the roadmap after each checkpoint. Focus on understanding ordering,
partitioning, consumer-group offsets, and failure recovery before tuning
performance.
