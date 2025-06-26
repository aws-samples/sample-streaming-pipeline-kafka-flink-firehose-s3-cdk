## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

import aws_cdk as core
import aws_cdk.assertions as assertions

from streaming_pipeline_kafka_flink_firehose_s3_cdk.streaming_pipeline_kafka_flink_firehose_s3_cdk_stack import StreamingPipelineKafkaFlinkFirehoseS3CdkStack

# example tests. To run these tests, uncomment this file along with the example
# resource in streaming_pipeline_kafka_flink_firehose_s3_cdk/streaming_pipeline_kafka_flink_firehose_s3_cdk_stack.py
def test_sqs_queue_created():
    app = core.App()
    stack = StreamingPipelineKafkaFlinkFirehoseS3CdkStack(app, "streaming-pipeline-kafka-flink-firehose-s3-cdk")
    template = assertions.Template.from_stack(stack)

#     template.has_resource_properties("AWS::SQS::Queue", {
#         "VisibilityTimeout": 300
#     })
