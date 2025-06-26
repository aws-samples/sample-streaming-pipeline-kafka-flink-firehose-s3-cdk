## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

from aws_cdk import Stack
from constructs import Construct
import json
import aws_cdk as cdk

# Import helper modules
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.firehose_helpers import FirehoseFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.nag_helpers import NagSuppressionHelper


class FirehoseToS3Stack(Stack):

    def __init__(self, scope: Construct, construct_id: str, msk_stack: cdk.Stack, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Load configuration from project_config.json
        with open("project_config.json", "r") as file:
            variables = json.load(file)
        
        # Extract configuration variables
        output_topic_name = variables["msk"]["topics"]["output_topic"]
        cluster_name = variables["msk"]["cluster_name"]
        firehose_buffering_hints = variables["firehose"]["buffering_hints"]
        
        # Extract resources from the MSK stack
        self.kafka_cluster_arn = msk_stack.kafka_cluster_arn
        self.firehose_bucket = msk_stack.firehose_bucket

        # Define Firehose configuration
        firehose_delivery_stream_name = f"{cluster_name}-to-s3"
        firehose_log_group_name = f"/aws/kinesisfirehose/{firehose_delivery_stream_name}"

        # Create Firehose IAM role
        self.firehose_role = FirehoseFactory.create_firehose_role(
            scope=self,
            id="KinesisFirehoseServiceRole",
            cluster_name=cluster_name,
            region=self.region,
            firehose_bucket=self.firehose_bucket,
            kafka_cluster_arn=self.kafka_cluster_arn,
            output_topic_name=output_topic_name,
            firehose_log_group_name=firehose_log_group_name,
        )

        # Create extended S3 destination configuration
        extended_s3_dest_config = FirehoseFactory.create_extended_s3_destination_config(
            firehose_bucket=self.firehose_bucket,
            firehose_role=self.firehose_role,
            firehose_buffering_hints=firehose_buffering_hints,
            firehose_log_group_name=firehose_log_group_name,
        )

        # Create Firehose delivery stream
        self.firehose_delivery_stream = FirehoseFactory.create_firehose_delivery_stream(
            scope=self,
            id="KDFfromMSKtoS3",
            delivery_stream_name=firehose_delivery_stream_name,
            kafka_cluster_arn=self.kafka_cluster_arn,
            output_topic_name=output_topic_name,
            firehose_role=self.firehose_role,
            extended_s3_dest_config=extended_s3_dest_config,
        )

        # Output Firehose information
        FirehoseFactory.output_firehose_info(
            scope=self,
            stack_name=self.stack_name,
            firehose_bucket=self.firehose_bucket,
            firehose_delivery_stream=self.firehose_delivery_stream,
            firehose_role=self.firehose_role,
        )

        #######################################################################
        ######################### CDK Nag Suppression #########################
        #######################################################################
        NagSuppressionHelper.suppress_firehose_role(
            scope=self,
            resources=[self.firehose_role],
        )

        NagSuppressionHelper.suppress_firehose_delivery_stream(
            scope=self,
            resources=[self.firehose_delivery_stream],
        )
