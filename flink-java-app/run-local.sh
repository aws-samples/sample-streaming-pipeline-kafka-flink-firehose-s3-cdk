#!/bin/bash

## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

# Kafka Flink Local Development Script
# This script helps you run the Kafka streaming job locally

set -e

echo "🚀 Starting Kafka Flink Local Development Environment"

# Function to check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        echo "❌ Docker is not running. Please start Docker and try again."
        exit 1
    fi
    echo "✅ Docker is running"
}

# Function to start Kafka
start_kafka() {
    echo "📦 Starting Kafka environment..."
    docker compose up -d
    
    echo "⏳ Waiting for Kafka to be ready..."
    sleep 15
    
    # Wait for Kafka to be fully ready
    echo "🔍 Checking Kafka readiness..."
    for i in {1..30}; do
        if docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 >/dev/null 2>&1; then
            echo "✅ Kafka is ready!"
            break
        fi
        echo "⏳ Waiting for Kafka... (attempt $i/30)"
        sleep 2
    done
    
    # Create topics if they don't exist
    echo "📝 Creating Kafka topics..."
    docker exec kafka kafka-topics --create --topic input_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists
    docker exec kafka kafka-topics --create --topic output_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists
    
    echo "✅ Kafka environment is ready!"
}

# Function to build the project
build_project() {
    echo "🔨 Building the project for local development..."
    mvn clean package -f pom-local.xml -q
    echo "✅ Project built successfully!"
}

# Function to run the Flink job
run_flink_job() {
    echo "🎯 Starting Flink job..."
    echo "📊 You can monitor the job at: http://localhost:8081 (Flink Web UI)"
    echo "🌐 You can monitor Kafka at: http://localhost:8080 (Kafka UI)"
    echo ""
    echo "💡 To send test messages, use:"
    echo "   echo '{\"datetime\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\", \"ticker\": \"AAPL\", \"price\": 150.25}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092"
    echo ""
    echo "🛑 Press Ctrl+C to stop the job"
    echo ""
    
    java -Dlocal.development=true -jar target/kafka-connectors-local-1.0.jar
}

# Function to stop everything
cleanup() {
    echo ""
    echo "🧹 Cleaning up..."
    docker compose down
    echo "✅ Cleanup complete!"
}

# Trap to cleanup on exit
trap cleanup EXIT

# Main execution
main() {
    case "${1:-run}" in
        "start-kafka")
            check_docker
            start_kafka
            ;;
        "build")
            build_project
            ;;
        "run")
            check_docker
            start_kafka
            build_project
            run_flink_job
            ;;
        "stop")
            docker compose down
            ;;
        "send-test-data")
            echo "📤 Sending test stock data..."
            echo '{"datetime": "'$(date -u +%Y-%m-%dT%H:%M:%SZ)'", "ticker": "AAPL", "price": 150.25}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
            echo '{"datetime": "'$(date -u +%Y-%m-%dT%H:%M:%SZ)'", "ticker": "GOOGL", "price": 2750.50}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
            echo '{"datetime": "'$(date -u +%Y-%m-%dT%H:%M:%SZ)'", "ticker": "TSLA", "price": 850.30}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
            echo "✅ Test data sent!"
            ;;
        "help"|"-h"|"--help")
            echo "Usage: $0 [command]"
            echo ""
            echo "Commands:"
            echo "  run              Start everything (default)"
            echo "  start-kafka      Start only Kafka environment"
            echo "  build            Build the project only"
            echo "  stop             Stop Kafka environment"
            echo "  send-test-data   Send sample stock data to Kafka"
            echo "  help             Show this help message"
            ;;
        *)
            echo "❌ Unknown command: $1"
            echo "Use '$0 help' for usage information"
            exit 1
            ;;
    esac
}

main "$@"
