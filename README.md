# Kafka Debug Utility

A lightweight open-source Kafka utility for developers to quickly **verify clusters, debug topics, and test producer/consumer flow** from local files.

Built for day-to-day engineering workflows where you want to answer:
- Is my Kafka cluster reachable?
- Are new messages arriving on my topics?
- Can I quickly publish test payloads without writing extra code?

## Why this tool

- **Zero UI overhead**: run a single JAR from terminal
- **File-driven publishing**: send JSON messages from a plain text file
- **Multi-topic consumption**: subscribe to multiple topics using comma-separated config
- **Jar-relative config**: reads `app.properties` and message file from the same folder as the JAR
- **Local dev ready**: includes Docker Compose for a single-node Kafka broker

## Features

- Consume and print new Kafka records in real time
- Produce JSON messages from `messages.txt` (one non-empty line = one JSON message)
- Independent producer and consumer topic configuration
- Simple property-based setup, no code changes needed
- Works well for smoke tests, integration checks, and debugging pipelines

## Quick Start

### 1) Start local Kafka (for development)

```bash
docker compose up -d
```

Kafka broker will be available at `localhost:9092`.

Stop local Kafka:

```bash
docker compose down
```

### 2) Build the utility

```bash
mvn clean package
```

Output artifact:

`target/kafka-file-client-1.0.0.jar`

### 3) Configure and run

Place these files in the same folder:
- `kafka-file-client-1.0.0.jar`
- `app.properties`
- `messages.txt` (or custom file configured by `messages.file`)

Run:

```bash
java -jar kafka-file-client-1.0.0.jar
```

## Configuration

Create `app.properties`:

```properties
bootstrap.servers=localhost:9092
consumer.topics=orders,payments,audit
producer.topic=orders
group.id=file-kafka-app-group
auto.offset.reset=latest
enable.auto.commit=true
poll.ms=1000
consumer.assignment.wait.ms=10000
messages.file=messages.txt
messages.json.validate=true
messages.json.pretty.print=true
topic.partitions=1
topic.replication.factor=1
acks=all
```

### Required properties

- `bootstrap.servers`
- `consumer.topics` (comma-separated)
- `producer.topic`

### Optional properties

- `group.id` (default: `file-kafka-app-group`)
- `auto.offset.reset` (default: `latest`)
- `enable.auto.commit` (default: `true`)
- `poll.ms` (default: `1000`)
- `consumer.assignment.wait.ms` (default: `10000`) waits for consumer partition assignment before publishing
- `consumer.assignment.strict` (default: `false`) if `true`, app exits when assignment is not confirmed in time
- `messages.file` (default: `messages.txt`)
- `messages.json.validate` (default: `true`)
- `messages.json.pretty.print` (default: `true`)
- `topic.partitions` (default: `1`) used when creating missing topics
- `topic.replication.factor` (default: `1`) used when creating missing topics
- `debug.enabled` (default: `false`) enables verbose debug diagnostics (poll counts and internal flow)
- `acks` (default: `all`)

### Backward compatibility

- Legacy `topic` is still supported as fallback when `consumer.topics` or `producer.topic` is not provided.

## Typical Developer Use Cases

- Validate connectivity to a new Kafka environment
- Verify that producers in another service are publishing correctly
- Observe fresh events on multiple topics during debugging
- Replay test events from file for integration checks
- Confirm topic wiring before promoting changes to higher environments

## Example Output

```text
Consumer started. Listening for new messages...
Produced -> topic=orders value={"event":"order.created","orderId":"A-1001","amount":125.50}
Consumed -> topic=orders partition=0 offset=12 key=null
value={
  "event" : "order.created",
  "orderId" : "A-1001",
  "amount" : 125.5
}
```

## JSON Message Format

- The `messages.txt` file should contain **one valid JSON object per line**.
- Empty lines are ignored.
- If `messages.json.validate=true`, app fails fast when an invalid JSON line is found.

## Contributing

Contributions are welcome. Issues and pull requests are encouraged for:
- authentication enhancements (SASL/SSL),
- richer message formats (JSON/headers/keys),
- continuous file tail publishing mode,
- better observability and output formatting.

## License

Use this project as an open-source Kafka debugging utility for development and testing workflows.
