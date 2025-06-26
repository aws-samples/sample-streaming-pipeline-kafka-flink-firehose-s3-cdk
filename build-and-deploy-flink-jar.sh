#!/bin/bash

## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

# Flink Kafka Application Deployment Script
# This script builds the JAR file and uploads it to S3

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Read configuration from project_config.json
CONFIG_FILE="./project_config.json"

# Check if config file exists
if [ ! -f "$CONFIG_FILE" ]; then
    echo -e "${RED}Error: Configuration file '$CONFIG_FILE' not found${NC}"
    echo "Please ensure project_config.json exists in the current directory"
    exit 1
fi

# Check if jq is installed
if ! command -v jq &> /dev/null; then
    echo -e "${RED}Error: jq is not installed or not in PATH${NC}"
    echo "Please install jq: https://stedolan.github.io/jq/download/"
    echo "On macOS: brew install jq"
    echo "On Ubuntu/Debian: sudo apt-get install jq"
    exit 1
fi

# Read configuration values
S3_BUCKET=$(jq -r '.artifact_bucket_name' "$CONFIG_FILE")
JAR_NAME=$(jq -r '.flink_jar_file_name' "$CONFIG_FILE")

# Validate configuration values
if [ "$S3_BUCKET" = "null" ] || [ -z "$S3_BUCKET" ]; then
    echo -e "${RED}Error: artifact_bucket_name not found or empty in $CONFIG_FILE${NC}"
    exit 1
fi

if [ "$JAR_NAME" = "null" ] || [ -z "$JAR_NAME" ]; then
    echo -e "${RED}Error: flink_jar_file_name not found or empty in $CONFIG_FILE${NC}"
    exit 1
fi

S3_KEY="${JAR_NAME}"

echo -e "${GREEN}✓ Configuration loaded from $CONFIG_FILE${NC}"
echo -e "${GREEN}  S3 Bucket: ${S3_BUCKET}${NC}"
echo -e "${GREEN}  JAR Name: ${JAR_NAME}${NC}"

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Flink Kafka Application Deployment   ${NC}"
echo -e "${BLUE}========================================${NC}"

# Check if AWS CLI is installed
if ! command -v aws &> /dev/null; then
    echo -e "${RED}Error: AWS CLI is not installed or not in PATH${NC}"
    echo "Please install AWS CLI: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html"
    exit 1
fi

# Check if Maven is installed
if ! command -v mvn &> /dev/null; then
    echo -e "${RED}Error: Maven is not installed or not in PATH${NC}"
    echo "Please install Maven: https://maven.apache.org/install.html"
    exit 1
fi

# Check AWS credentials
echo -e "${YELLOW}Checking AWS credentials...${NC}"
if ! aws sts get-caller-identity &> /dev/null; then
    echo -e "${RED}Error: AWS credentials not configured or invalid${NC}"
    echo "Please configure AWS credentials using 'aws configure' or environment variables"
    exit 1
fi

AWS_ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
AWS_REGION=$(aws configure get region || echo "not found")
echo -e "${GREEN}✓ AWS Account: ${AWS_ACCOUNT}${NC}"
echo -e "${GREEN}✓ AWS Region: ${AWS_REGION}${NC}"

# Check if S3 bucket exists and is accessible
echo -e "${YELLOW}Checking S3 bucket access...${NC}"
if ! aws s3 ls "s3://${S3_BUCKET}" &> /dev/null; then
    echo -e "${RED}Error: Cannot access S3 bucket '${S3_BUCKET}'${NC}"
    echo "Please ensure:"
    echo "1. The bucket exists"
    echo "2. You have read/write permissions to the bucket"
    echo "3. The bucket is in the correct region"
    exit 1
fi
echo -e "${GREEN}✓ S3 bucket '${S3_BUCKET}' is accessible${NC}"

# Clean and build the project
echo -e "${YELLOW}Building the application...${NC}"
echo "Running: mvn clean package in flink-java-app directory"
if (cd flink-java-app && mvn clean package -q); then
    echo -e "${GREEN}✓ Build successful${NC}"
else
    echo -e "${RED}Error: Build failed${NC}"
    exit 1
fi

# Check if JAR file was created
if [ ! -f "flink-java-app/target/${JAR_NAME}" ]; then
    echo -e "${RED}Error: JAR file 'flink-java-app/target/${JAR_NAME}' not found${NC}"
    exit 1
fi

# Get JAR file size
JAR_SIZE=$(ls -lh "flink-java-app/target/${JAR_NAME}" | awk '{print $5}')
echo -e "${GREEN}✓ JAR file created: ${JAR_SIZE}${NC}"

# Upload to S3
echo -e "${YELLOW}Uploading to S3...${NC}"
echo "Uploading to: s3://${S3_BUCKET}/${S3_KEY}"

if aws s3 cp "flink-java-app/target/${JAR_NAME}" "s3://${S3_BUCKET}/${S3_KEY}"; then
    echo -e "${GREEN}✓ Upload successful${NC}"
else
    echo -e "${RED}Error: Upload failed${NC}"
    exit 1
fi

# Verify upload
echo -e "${YELLOW}Verifying upload...${NC}"
if aws s3 ls "s3://${S3_BUCKET}/${S3_KEY}" &> /dev/null; then
    S3_SIZE=$(aws s3 ls "s3://${S3_BUCKET}/${S3_KEY}" | awk '{print $3}')
    echo -e "${GREEN}✓ File verified in S3 (${S3_SIZE} bytes)${NC}"
else
    echo -e "${RED}Error: File not found in S3 after upload${NC}"
    exit 1
fi

# Generate S3 URI
S3_URI="s3://${S3_BUCKET}/${S3_KEY}"

echo -e "${BLUE}========================================${NC}"
echo -e "${GREEN}         DEPLOYMENT SUCCESSFUL          ${NC}"
echo -e "${BLUE}========================================${NC}"
echo -e "${GREEN}JAR File: ${JAR_NAME}${NC}"
echo -e "${GREEN}S3 URI: ${S3_URI}${NC}"
echo -e "${GREEN}Size: ${JAR_SIZE}${NC}"
