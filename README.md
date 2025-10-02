# Kafka Learning Project

A Python-based project for learning Apache Kafka with practical examples of producers and consumers.

## Project Structure

```
kafka/
├── producers/           # Kafka producer examples
│   └── simple_producer.py
├── consumers/          # Kafka consumer examples
│   └── simple_consumer.py
├── config/             # Configuration files
├── examples/           # Additional examples and utilities
├── .venv/              # Python virtual environment
├── requirements.txt    # Python dependencies
└── README.md          # This file
```

## Prerequisites

- Python 3.7 or higher
- Apache Kafka cluster (local or remote)
- Access to Kafka brokers

## Setup

### 1. Virtual Environment

The project includes a Python virtual environment in the `.venv` directory. To activate it:

```powershell
# Windows PowerShell
.venv\Scripts\activate.ps1

# Windows Command Prompt
.venv\Scripts\activate.bat
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Kafka Setup

Make sure you have Apache Kafka running. For local development:

1. Download and extract Kafka from [Apache Kafka Downloads](https://kafka.apache.org/downloads)
2. Start Zookeeper:
   ```bash
   bin\windows\zookeeper-server-start.bat config\zookeeper.properties
   ```
3. Start Kafka server:
   ```bash
   bin\windows\kafka-server-start.bat config\server.properties
   ```

## Usage

### Producer Example

The simple producer demonstrates how to send messages to a Kafka topic:

```python
from producers.simple_producer import SimpleProducer

# Create producer
producer = SimpleProducer()

# Send a message
message = {
    "user": "john_doe",
    "action": "login",
    "timestamp": 1234567890
}

producer.send_message("user_events", message, key="login")
producer.close()
```

Run the producer example:
```bash
python producers/simple_producer.py
```

### Consumer Example

The simple consumer demonstrates how to read messages from a Kafka topic:

```python
from consumers.simple_consumer import SimpleConsumer

# Create consumer
consumer = SimpleConsumer(
    topics=['user_events'],
    group_id='my-consumer-group'
)

# Start consuming
consumer.consume_messages()
```

Run the consumer example:
```bash
python consumers/simple_consumer.py
```

## Key Features

### Producer Features
- JSON serialization
- Error handling and retries
- Batch message sending
- Configurable producer settings
- Proper resource cleanup

### Consumer Features
- JSON deserialization
- Multiple topic subscription
- Consumer group management
- Offset management
- Graceful shutdown handling
- Custom message processing

## Configuration

### Producer Configuration
- `acks='all'`: Wait for all replicas to acknowledge
- `retries=3`: Retry failed sends
- `batch_size=16384`: Batch messages for efficiency
- `linger_ms=10`: Wait time for batching

### Consumer Configuration
- `auto_offset_reset='earliest'`: Start from beginning if no offset
- `enable_auto_commit=True`: Automatically commit offsets
- `session_timeout_ms=30000`: Session timeout
- `max_poll_records=100`: Max records per poll

## Topic Management

Create topics using Kafka command-line tools:

```bash
# Create a topic
bin\windows\kafka-topics.bat --create --topic user_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# List topics
bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092

# Describe a topic
bin\windows\kafka-topics.bat --describe --topic user_events --bootstrap-server localhost:9092
```

## Testing

### Send Test Messages

1. Run the producer script to send sample messages
2. Run the consumer script in another terminal to see the messages

### Manual Testing

You can also use Kafka's built-in console tools:

```bash
# Console producer
bin\windows\kafka-console-producer.bat --topic user_events --bootstrap-server localhost:9092

# Console consumer
bin\windows\kafka-console-consumer.bat --topic user_events --bootstrap-server localhost:9092 --from-beginning
```

## Common Issues

### Connection Issues
- Ensure Kafka is running on the correct port (default: 9092)
- Check firewall settings
- Verify network connectivity

### Offset Issues
- Use `seek_to_beginning()` or `seek_to_end()` methods to reset consumer position
- Check consumer group status

### Serialization Issues
- Ensure messages are JSON serializable
- Handle Unicode characters properly

## Next Steps

1. Explore different message formats (Avro, Protobuf)
2. Implement custom partitioners
3. Add monitoring and metrics
4. Experiment with different consumer strategies
5. Implement error handling and dead letter queues

## Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [kafka-python Documentation](https://kafka-python.readthedocs.io/)
- [Kafka Quickstart Guide](https://kafka.apache.org/quickstart)