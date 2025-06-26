#!/bin/bash

## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

# Script to send sample stock data to Kafka
echo "📤 Sending sample stock data to input_topic..."

# Sample data matching your format
echo '{"datetime": "2025-06-25T13:20:40Z", "ticker": "META", "price": 171.12}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
echo '{"datetime": "2025-06-25T13:21:40Z", "ticker": "INTC", "price": 384.58}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
echo '{"datetime": "2025-06-25T13:21:39Z", "ticker": "AMZN", "price": 285.37}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
echo '{"datetime": "2025-06-25T13:22:40Z", "ticker": "MSFT", "price": 129.76}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092
echo '{"datetime": "2025-06-25T13:22:39Z", "ticker": "AMD", "price": 479.83}' | docker exec -i kafka kafka-console-producer --topic input_topic --bootstrap-server localhost:9092

echo "✅ Sample data sent successfully!"
echo "💡 You can monitor the output_topic with:"
echo "   docker exec -it kafka kafka-console-consumer --topic output_topic --bootstrap-server localhost:9092 --from-beginning"
