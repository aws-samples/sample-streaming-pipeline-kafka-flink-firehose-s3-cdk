# Flink Kafka Source & Sink Examples

* Flink version: 1.20
* Flink API: DataStream API
* Language: Java (11)
* Kafka Connector version: 3.3.0-1.20

## 🎯 What This Project Does

This is a **Kafka Streaming Job** built with **Amazon Managed Service for Apache Flink** that demonstrates how to build a complete Kafka streaming application using [Apache Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/). The application:

- ✅ **Reads** stock price data from a Kafka topic (`input_topic`)
- ✅ **Processes** it using Flink's DataStream API
- ✅ **Writes** the results to another Kafka topic (`output_topic`)
- ✅ **Supports** both local development and Amazon MSK deployment
- ✅ **Handles** JSON serialization/deserialization automatically

### Key Features

- **Modern Kafka Integration**: Uses the latest `KafkaSource` and `KafkaSink` connectors (Flink 1.20)
- **Environment-Aware Configuration**: Automatically detects local vs AWS environments
- **Local Development Ready**: Complete Docker-based setup for local development
- **Production Ready**: Configured for Amazon MSK with AWS IAM authentication
- **JSON Processing**: Handles structured stock data with proper serialization/deserialization
- **Monitoring**: Integrated Flink Web UI and Kafka UI for development

### Data Model

The application processes stock market data with the following JSON structure:

```json
{
  "datetime": "2025-06-25T13:30:00Z",
  "ticker": "AMZN", 
  "price": 210.25
}
```

This structure is defined in the `Stock.java` class with proper Jackson annotations for JSON serialization.

### Application Flow

1. **Source**: Reads JSON messages from `input_topic` using `KafkaSource`
2. **Processing**: Logs each stock record (can be extended with custom business logic)
3. **Sink**: Writes processed records to `output_topic` using `KafkaSink` with ticker symbol as the key

### Delivery Guarantees

This example uses **at-least-once** delivery guarantees for the Kafka sink, which provides a good balance between performance and reliability. The configuration can be adjusted based on your specific requirements:

- **At-least-once**: Current configuration, good performance with potential duplicates
- **Exactly-once**: Available but adds overhead and latency (see [Kafka transactions documentation](https://www.confluent.io/blog/transactions-apache-kafka/))

For more details on delivery guarantees, refer to the [Flink Kafka sink documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance).

### Architecture

![Flink Example](images/flink-example.png)

The application supports both local development and AWS deployment:
- **Local**: Uses Docker containers for Kafka, Zookeeper, and Kafka UI
- **AWS**: Integrates with Amazon MSK using IAM authentication

## 📋 Prerequisites

Before running this project, ensure you have the following installed:

### Required Software

#### 1. Docker Desktop Installation

**For macOS:**
```bash
# Option 1: Download from Docker website
# Visit https://docs.docker.com/desktop/install/mac-install/
# Download Docker Desktop for Mac and install

# Option 2: Using Homebrew
brew install --cask docker
```

**For Windows:**
```bash
# Visit https://docs.docker.com/desktop/install/windows-install/
# Download Docker Desktop for Windows and install
# Ensure WSL 2 is enabled for better performance
```

**For Linux (Ubuntu/Debian):**
```bash
# Update package index
sudo apt-get update

# Install Docker
sudo apt-get install docker.io docker-compose

# Add your user to docker group (to run without sudo)
sudo usermod -aG docker $USER

# Log out and back in, then test
docker --version
```

**Verify Docker Installation:**
```bash
# Check Docker version
docker --version

# Check Docker Compose version
docker compose version

# Test Docker is running
docker run hello-world
```

#### 2. Java 11+ Installation

**For macOS:**
```bash
# Using Homebrew
brew install openjdk@11

# Or download from Oracle/Amazon Corretto
```

**For Windows:**
```bash
# Download Amazon Corretto 11 from:
# https://docs.aws.amazon.com/corretto/latest/corretto-11-ug/downloads-list.html
```

**For Linux:**
```bash
# Ubuntu/Debian
sudo apt-get install openjdk-11-jdk

# Verify installation
java -version
```

#### 3. Maven Installation

**For macOS:**
```bash
brew install maven
```

**For Windows:**
```bash
# Download from https://maven.apache.org/download.cgi
# Or use package manager like Chocolatey:
choco install maven
```

**For Linux:**
```bash
sudo apt-get install maven
```

**Verify Maven:**
```bash
mvn --version
```

## 🚀 Quick Start - Local Development

### Option 1: Use the Helper Script (Recommended)

1. **Make scripts executable**:
   ```bash
   chmod +x run-local.sh
   chmod +x send-sample-data.sh
   ```

2. **Start the complete environment**:
   ```bash
   ./run-local.sh
   ```
   
   This single command will:
   - Start Kafka and Zookeeper containers via Docker Compose
   - Wait for Kafka to be ready and create required topics (`input_topic`, `output_topic`)
   - Build the Java application using Maven
   - Start the Flink streaming job with Web UI enabled

3. **Monitor your setup**:
   - **Flink Web UI**: http://localhost:8081 - Monitor job status, metrics, and logs
   - **Kafka UI**: http://localhost:8080 - View topics, messages, and consumer groups
   - **Console logs**: Watch the terminal for real-time processing logs

4. **Send test data** (in a new terminal):
   ```bash
   ./send-sample-data.sh
   ```
   
   Or send custom data:
   ```bash
   echo '{"datetime": "2025-06-25T13:30:00Z", "ticker": "AAPL", "price": 150.25}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
   ```

5. **Monitor output** (in another terminal):
   ```bash
   docker exec -it kafka kafka-console-consumer --topic output_topic --bootstrap-server localhost:9092 --from-beginning
   ```

6. **Stop everything**:
   Press `Ctrl+C` in the main terminal, or run:
   ```bash
   ./run-local.sh stop
   ```

### Option 2: Manual Steps

If you prefer to run commands manually:

1. **Start Kafka Environment**
   ```bash
   docker compose up -d
   ```

2. **Wait for Kafka to be ready and create topics**
   ```bash
   # Wait for Kafka to start (about 15-30 seconds)
   docker exec kafka kafka-topics --create --topic input_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists
   docker exec kafka kafka-topics --create --topic output_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists
   ```

3. **Build the Project**
   ```bash
   mvn clean package -f pom-local.xml
   ```

4. **Run the Flink Job**
   ```bash
   java -Dlocal.development=true -jar target/kafka-connectors-local-1.0.jar
   ```

### Available Commands

The `run-local.sh` script provides several convenient commands:

| Command | Description |
|---------|-------------|
| `./run-local.sh` | Start everything (default) |
| `./run-local.sh start-kafka` | Start only Kafka environment |
| `./run-local.sh build` | Build the project only |
| `./run-local.sh send-test-data` | Send sample stock data |
| `./run-local.sh stop` | Stop Kafka environment |
| `./run-local.sh help` | Show help message |

## 📤 Sending Test Data

### Send Individual Messages
```bash
echo '{"datetime": "2025-06-25T13:30:00Z", "ticker": "AAPL", "price": 150.25}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
```

### Send Multiple Messages
```bash
./run-local.sh send-test-data
```

### Using the Sample Data Script
```bash
./send-sample-data.sh
```

## 📊 Monitoring and Debugging

### Web Interfaces

- **Flink Web UI**: http://localhost:8081 
  - Monitor job status, metrics, and logs
  - View task managers and job graph
  - Check checkpoints and savepoints

- **Kafka UI**: http://localhost:8080
  - View topics, messages, and consumer groups
  - Monitor partition details and consumer lag
  - Send test messages directly from the UI

### Log Monitoring

✅ **Success indicators in logs:**
```
INFO  com.amazonaws.services.msf.KafkaStreamingJob [] - Running in local development mode
INFO  com.amazonaws.services.msf.KafkaStreamingJob [] - Received stock data: Stock{...}
```

❌ **Error indicators to watch for:**
```
ERROR - Connection refused
WARN  - Failed to commit consumer offsets
```

### Manual Kafka Commands

```bash
# List all topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Consume messages from input topic
docker exec kafka kafka-console-consumer --topic input_topic --bootstrap-server localhost:9092 --from-beginning

# Consume messages from output topic
docker exec kafka kafka-console-consumer --topic output_topic --bootstrap-server localhost:9092 --from-beginning

# Check consumer group status
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group my-group
```

## 🔧 Project Structure

```
├── src/main/java/com/amazonaws/services/msf/
│   ├── KafkaStreamingJob.java    # Main Flink application
│   └── Stock.java                # Data model for stock messages
├── src/main/resources/
│   ├── flink-application-properties-dev.json  # Local config
│   └── log4j2.properties         # Logging configuration
├── docker-compose.yml            # Local Kafka setup
├── run-local.sh                  # Local development script
├── send-sample-data.sh          # Test data script
├── pom.xml                      # Maven config for AWS
├── pom-local.xml               # Maven config for local development
└── images/                     # Architecture diagrams
```

## 🛠️ Shell Scripts Explained

This project includes two important shell scripts in the root directory:

### 1. `run-local.sh` - Local Development Script

**Purpose**: Automates the entire local development workflow

**What it does**:
- ✅ Checks if Docker is running
- ✅ Starts Kafka and Zookeeper containers
- ✅ Waits for Kafka to be fully ready
- ✅ Creates required topics (`input_topic`, `output_topic`)
- ✅ Builds the project using the local Maven configuration
- ✅ Runs the Flink job with local development settings
- ✅ Provides cleanup on exit

**When to use**: For local development, testing, and debugging

**Key features**:
- Automatic environment setup
- Built-in health checks
- Test data generation
- Graceful cleanup

## ⚙️ Runtime Configuration

The application uses different configuration sources depending on the environment:

- **Amazon Managed Service for Apache Flink**: Configuration is read from *Runtime Properties*
- **Local Development**: Configuration is read from [`src/main/resources/flink-application-properties-dev.json`](src/main/resources/flink-application-properties-dev.json)

### Configuration Parameters

The application expects configuration under the `FlinkApplicationProperties` property group:

| Parameter | Description | Default Value | Example |
|-----------|-------------|---------------|---------|
| `bootstrap.servers` | Kafka cluster bootstrap servers | `localhost:9092` | `localhost:9092` |
| `input.topic` | Source topic name | `input_topic` | `stock-input` |
| `output.topic` | Destination topic name | `output_topic` | `stock-output` |
| `group.id` | Consumer group ID | `my-group` | `stock-processor-group` |
| `startTimestamp` | Start reading from timestamp (optional) | - | `1640995200000` |

### Local Development Configuration

The local configuration file (`flink-application-properties-dev.json`) contains:

```json
[
  {
    "PropertyGroupId": "FlinkApplicationProperties",
    "PropertyMap": {
      "bootstrap.servers": "localhost:9092",
      "input.topic": "input_topic",
      "output.topic": "output_topic",
      "group.id": "my-group"
    }
  }
]
```

### Amazon MSK Configuration

When running on AWS, the application automatically configures Amazon MSK IAM authentication. The following properties are automatically set for non-local environments:

- `security.protocol`: `SASL_SSL`
- `sasl.mechanism`: `AWS_MSK_IAM`
- `sasl.jaas.config`: `software.amazon.msk.auth.iam.IAMLoginModule required;`
- `sasl.client.callback.handler.class`: `software.amazon.msk.auth.iam.IAMClientCallbackHandler`

### Environment Detection

The application automatically detects the runtime environment:

- **Local Environment**: Uses local configuration file and plain Kafka connection
- **AWS Environment**: Uses Runtime Properties and enables MSK IAM authentication

This smart configuration allows the same codebase to work seamlessly in both local development and AWS production environments.

## 🐳 Docker Setup Details

When you run `./run-local.sh`, the following Docker images are automatically downloaded and configured:

### Docker Images Used

1. **Zookeeper** (`confluentinc/cp-zookeeper:7.4.0`):
   - **Purpose**: Coordination service for Kafka cluster
   - **Port**: 2181
   - **Size**: ~300MB

2. **Kafka** (`confluentinc/cp-kafka:7.4.0`):
   - **Purpose**: Message broker for streaming data
   - **Ports**: 9092 (external), 29092 (internal), 9101 (JMX)
   - **Size**: ~700MB

3. **Kafka UI** (`provectuslabs/kafka-ui:latest`):
   - **Purpose**: Web-based management interface for Kafka
   - **Port**: 8080
   - **Size**: ~200MB


### Clean Restart

```bash
# Stop everything and clean up
./run-local.sh stop
docker system prune -f
./run-local.sh
```

### Debug Mode

To run with more verbose logging:
```bash
# Edit log4j2.properties and change level to DEBUG
# Then rebuild and run
mvn clean package -f pom-local.xml
java -Dlocal.development=true -jar target/kafka-connectors-local-1.0.jar
```

## 🎯 Running in IntelliJ IDEA

> Due to Amazon MSK VPC networking, to run this example on your machine you need to set up network connectivity to the VPC where Amazon MSK is deployed, for example with a VPN.
> Alternatively, you can use a local Kafka installation, for example in a container.
> Setting up the connectivity or a local containerized Kafka depends on your set up and is out of scope for this example.

You can run this example directly in IntelliJ, without any local Flink cluster or local Flink installation.

See [Running examples locally](https://github.com/aws-samples/amazon-managed-service-for-apache-flink-examples/blob/main/java/running-examples-locally.md) for details.


## 🎉 Success Indicators

When everything is working correctly, you should see:

✅ **Docker containers running**:
```bash
docker ps
# Should show: kafka, zookeeper, kafka-ui containers
```

✅ **Flink job consuming from the topic**:
```
INFO  com.amazonaws.services.msf.KafkaStreamingJob [] - Running in local development mode
INFO  com.amazonaws.services.msf.KafkaStreamingJob [] - Received stock data: Stock{datetime='2025-06-25T13:30:00Z', ticker='AAPL', price=150.25}
```

✅ **Topics created and accessible**:
```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
# Should show: input_topic, output_topic
```

✅ **Web UIs accessible**:
- Flink Web UI: http://localhost:8081
- Kafka UI: http://localhost:8080

✅ **Messages flowing through the pipeline**:
- Send test data and see it processed in real-time
- Check output topic for processed messages

## 🧹 Cleanup

```bash
# Stop everything
./run-local.sh stop
```
