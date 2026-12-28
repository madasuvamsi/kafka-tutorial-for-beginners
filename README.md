# Learn Apache Kafka with Python

This guide takes you from Kafka fundamentals to a small, reliable event-driven
application. Plan on about **six weeks at 4–6 hours per week**; go faster or
slower as needed. The visual roadmap is in [roadmap.svg](roadmap.svg), and you
can regenerate it with [roadmap.py](roadmap.py).

![Visual roadmap for learning Kafka with Python](roadmap.svg)

Open the [interactive Docker-to-partitions diagram](kafka-docker-animation.html)
to step through the local two-broker setup. The next diagram layer can add
producers and consumers.

![Animated preview of the Kafka Docker flow: brokers, partitions, producer, and consumer](kafka-docker-flow.gif)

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

   `python3 -m venv .venv` creates an isolated Python environment in the
   project folder. `source .venv/bin/activate` activates it in the current
   terminal, so `python` and `pip` refer to that environment. The final
   command installs the Confluent Kafka client library into it; it does not
   install or start a Kafka broker.

   If `.venv` already exists, just activate it and install or verify the
   package as needed.
2. Verify that the client imports in this environment:

   ```bash
   python -c "from confluent_kafka import Producer, Consumer; print('Kafka client ready')"
   ```

   `python -c` runs the quoted Python code without creating a script file.
   Importing `Producer` and `Consumer` checks that the package is installed
   and importable by the active interpreter; it does not connect to Kafka.

3. Create a Docker network and persistent data volumes, then generate a shared
   cluster ID:

   ```bash
   docker network create kafka-cluster
   docker volume create kafka-node1-data
   docker volume create kafka-node2-data
   CLUSTER_ID=$(docker run --rm apache/kafka:4.1.1 \
     /opt/kafka/bin/kafka-storage.sh random-uuid)
   ```

   **What these commands do:**

   - `docker network create kafka-cluster` creates a private Docker network.
     The brokers can use Docker DNS names to find each other on this network
     instead of relying on changing container IP addresses.
   - `docker volume create kafka-node1-data` and
     `docker volume create kafka-node2-data` create named storage volumes,
     one per broker. Kafka writes its logs and metadata to these volumes, so
     deleting or recreating a container does not by itself delete the data.
   - `CLUSTER_ID=$(...)` runs the command inside `$()` and stores its output
     in the shell variable `CLUSTER_ID`.
   - `docker run --rm apache/kafka:4.1.1 ... random-uuid` starts a temporary
     container from the Kafka 4.1.1 image and asks Kafka's storage tool to
     generate a cluster ID. `--rm` removes that temporary container after the
     tool exits; it does not remove the named volumes.

   Both brokers must be configured with this same ID. The variable exists
   only in the current terminal session. If you open a new terminal, restore
   the original ID before starting the brokers. Do not generate a new ID for
   volumes that already contain formatted Kafka data; the ID must match the
   identity used to format that data.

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

   **Docker options:**

   - `-d` starts the container in the background and prints its container ID.
   - `--name kafka-local` gives it a stable name for commands such as
     `docker logs kafka-local` and `docker exec kafka-local ...`.
   - `--network kafka-cluster` connects it to the network from step 3.
     `--network-alias kafka-local` makes that name resolvable by other
     containers on the network.
   - `-p 9092:9092` forwards port 9092 on your computer to port 9092 in the
     container. The syntax is `host-port:container-port`.
   - `-v kafka-node1-data:/var/lib/kafka/data` mounts broker 1's named volume
     at Kafka's configured data directory.
   - `apache/kafka:4.1.1` selects the Kafka image and version to run.

   **Kafka settings:**

   - `CLUSTER_ID="$CLUSTER_ID"` passes the ID generated in step 3 into the
     container. Kafka uses it to associate this node's formatted storage with
     the correct cluster.
   - `KAFKA_NODE_ID=1` assigns this broker the unique node ID `1`.
   - `KAFKA_PROCESS_ROLES=broker,controller` makes node 1 both a broker
     (stores partitions and handles client requests) and a KRaft controller
     (manages cluster metadata and coordination).
   - `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-local:9093` lists the KRaft
     controller voters. Here, node 1 is the only voter, reachable by other
     containers at `kafka-local` on port `9093`.
   - `KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER` tells Kafka to use the
     listener named `CONTROLLER` for controller-to-controller communication.
   - `KAFKA_LISTENERS` tells Kafka which addresses and ports to bind inside
     the container:
     - `INTERNAL://:19092` accepts broker/client traffic on port `19092`.
     - `PLAINTEXT://:9092` accepts client traffic on port `9092`.
     - `CONTROLLER://:9093` accepts KRaft controller traffic on port `9093`.
   - `KAFKA_ADVERTISED_LISTENERS` gives clients the addresses to use after
     they connect and request Kafka metadata. Programs on your computer use
     `localhost:9092`; containers on `kafka-cluster` use
     `kafka-local:19092`. These addresses differ because `localhost` inside a
     container refers to that container, not to your computer.
   - `KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL` selects the `INTERNAL`
     listener for broker-to-broker traffic. This is the address the second
     broker will use to communicate with broker 1.
   - `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` maps the three listener names to
     Kafka's `PLAINTEXT` protocol. This learning setup does not enable TLS
     encryption or client authentication; use appropriate security settings
     outside a local trusted environment.
   - `KAFKA_LOG_DIRS=/var/lib/kafka/data` tells Kafka where to store its
     partition logs and other broker data. The volume mount above makes this
     directory persistent.
   - `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` sets the replication factor
     for Kafka's internal consumer-offsets topic.
   - `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1` and
     `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1` set the transaction-state
     topic's replication and minimum in-sync replica count. These values let
     Kafka initialize with only one broker.

   The command publishes only host port `9092`; ports `19092` and `9093` are
   intended for communication over the Docker network. This is a local
   learning configuration, not a highly available cluster: it has one
   controller voter and the internal-topic replication factors are `1`.

5. Wait for the first broker to respond before starting the second:

   ```bash
   until docker exec kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh \
     --bootstrap-server kafka-local:19092 >/dev/null 2>&1; do sleep 2; done
   ```

   `docker exec` runs a command inside the already-running `kafka-local`
   container. Kafka's `kafka-broker-api-versions.sh` makes a broker API
   request to `kafka-local:19092`; a successful response means the broker is
   ready to handle Kafka requests. The shell's `until` loop retries every two
   seconds until that command succeeds. `>/dev/null 2>&1` hides repeated
   output and errors while the broker is still starting. This check is why
   the second broker is not started immediately after the first `docker run`.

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

   This is another `docker run -d`, with a separate container name,
   `kafka-broker-2`, and a separate data volume, `kafka-node2-data`.
   `KAFKA_NODE_ID=2` gives it a unique ID, while
   `KAFKA_PROCESS_ROLES=broker` makes it a broker without a controller role.
   It uses the same `CLUSTER_ID` and connects to the controller voter at
   `kafka-local:9093`. Its internal listener is `kafka-broker-2:19094`;
   clients on your computer use `localhost:9094`, which is published by
   `-p 9094:9094`. The listener protocol map mirrors broker 1 so the internal
   and client listeners use plaintext. The image tag is the same so both
   brokers run Kafka 4.1.1.

7. Verify the broker is reachable using the Python client:

   ```bash
   python - <<'PY'
   from confluent_kafka.admin import AdminClient

   metadata = AdminClient({"bootstrap.servers": "localhost:9092"}).list_topics(timeout=5)
   print(f"Connected to cluster {metadata.cluster_id}; brokers: {sorted(metadata.brokers)}")
   PY
   ```

   `python - <<'PY' ... PY` feeds a short Python program to the active
   interpreter through standard input; the quoted `PY` marks the end of that
   program. `AdminClient` is the Kafka client's administration API.
   `bootstrap.servers` gives it the host-accessible bootstrap address,
   `localhost:9092`, and `list_topics(timeout=5)` requests cluster metadata
   with a five-second timeout. The final line prints the cluster ID and
   broker IDs from the response. Seeing both broker IDs confirms both brokers
   have joined the cluster.

   Use `localhost:9092` as the bootstrap address for Python clients. For a
   later session, start the primary broker, wait for it to be ready, then start
   the second broker:

   ```bash
   docker start kafka-local
   until docker exec kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh \
     --bootstrap-server kafka-local:19092 >/dev/null 2>&1; do sleep 2; done
   docker start kafka-broker-2
   ```

   `docker start` starts existing, stopped containers; it keeps their original
   configuration and reuses their named volumes. The readiness loop is
   repeated because the first broker must be running as controller before
   broker 2 can join. Start the brokers in this order; the loop exits only
   once broker 1 answers.

   Stop the brokers when finished:

   ```bash
   docker stop kafka-broker-2 kafka-local
   ```

   `docker stop` asks both containers to shut down cleanly. It does not remove
   the containers or their named volumes, so `docker start` can bring them
   back with their existing Kafka data.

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

`docker start` here starts the two previously created UI containers. The UI
needs Kafka to be running so it can connect to the configured `local` cluster.
The proxy should also be running for your Mac's browser to reach the UI at
`http://localhost:8081`.

Stop them when finished:

```bash
docker stop kafka-ui-proxy kafka-ui kafka-broker-2 kafka-local
```

This stops the proxy, UI, and both brokers without deleting their containers,
configuration, or Kafka data volumes. Starting the same containers later
doesn't require recreating them.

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

In the first command, `--network host` lets the UI container connect to Kafka
through `localhost:9092`; the two environment variables name the UI cluster
and set its Kafka bootstrap address. `-d` runs it in the background.

The second command creates a small Alpine-based TCP forwarder. `--restart
unless-stopped` restarts it after a Docker restart unless you explicitly stop
it, and `-p 8081:8080` publishes the proxy's port 8080 as port 8081 on your
Mac. The shell command installs `socat` without keeping Alpine's package
index (`apk add --no-cache`) and then replaces the shell with `socat`.
`TCP-LISTEN:8080,fork,reuseaddr` accepts browser connections on the proxy,
forking to handle multiple connections and allowing the port to be reused.
`TCP:172.17.0.1:8080` forwards those connections to the UI's host-networked
port through this Docker bridge gateway. That gateway is specific to this
Docker Desktop setup and may differ on another machine.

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

`docker exec kafka-local` runs Kafka's topic-management script inside broker
1's container. The bootstrap address uses the container's internal listener.
`--create` creates a topic named `orders` with three partitions; the
replication factor of two asks Kafka to keep two copies of each partition on
different brokers. Both brokers must be running for this configuration to
succeed. Kafka chooses the replica placement; the replication factor does not
mean there are two extra copies in addition to the original.

Describe the topic to confirm the configuration and that both replicas are in
the ISR (in-sync replica) list:

```bash
docker exec kafka-local /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-local:19092 --describe --topic orders
```

This uses the same tool and internal bootstrap address, but `--describe`
reads and prints the topic's partition count, leaders, replicas, and ISR
members instead of changing the topic. A replica listed in ISR is currently
caught up enough to be considered in sync with its partition leader.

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

   This runs the consumer with the project's virtual-environment interpreter.
   `--once` tells the script to exit after processing one event, which is
   convenient for a short demonstration.

2. In terminal 2, send an event:

   ```bash
   .venv/bin/python producer.py
   ```

   This runs the producer using the same environment. With no options, it
   creates a new order event and uses the default message key,
   `customer-42`, then sends it to the `orders` topic.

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

Each command starts a separate consumer process. The shared `--group-id`
makes them members of the same consumer group, so Kafka distributes topic
partitions between them rather than delivering every record to both. The
different `--name` values make it easier to tell their log output and
assignments apart.

In a third terminal, send orders with different customer keys:

```bash
for key in customer-01 customer-02 customer-03 customer-04 customer-05 customer-06 \
           customer-07 customer-08 customer-09 customer-10 customer-11 customer-12; do
  .venv/bin/python producer.py --customer-id "$key"
done
```

This shell `for` loop assigns each listed customer ID to `key` in turn and
runs the producer once for each value. The quoted `"$key"` preserves the
customer ID as one argument. `--customer-id` sets both the event's customer
ID and its Kafka message key; Kafka uses that key to select a partition.
Because the loop starts a new producer process for each event, it is easy to
follow the delivery output, though it is less efficient than sending a batch
from one long-running producer.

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
