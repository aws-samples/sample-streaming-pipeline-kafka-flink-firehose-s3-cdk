## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

from aws_cdk import (
    Stack,
    aws_ec2 as ec2,
    CfnOutput,
)
from constructs import Construct
import json
import aws_cdk as cdk

# Import helper modules
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.helper import get_topic_name, get_group_name
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.security_group_helpers import SecurityGroupFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.flink_helpers import FlinkFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.nag_helpers import NagSuppressionHelper


class FlinkStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        msk_stack: cdk.Stack,
        lifetime_batch_table=None,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Load configuration from project_config.json
        with open("project_config.json", "r") as file:
            variables = json.load(file)

        # Extract resources from the MSK stack
        self.vpc = msk_stack.vpc
        self.msk_cluster_arn = msk_stack.kafka_cluster_arn
        self.output_bucket = msk_stack.output_bucket
        self.artifact_bucket = msk_stack.artifact_bucket
        self.msk_bootstrap_brokers = msk_stack.msk_bootstrap_brokers

        # Import the security group using CloudFormation export
        kafka_security_group_id = cdk.Fn.import_value("KafkaSecurityGroupId")
        kafka_security_group = ec2.SecurityGroup.from_security_group_id(
            self,
            "ImportedKafkaSG",
            security_group_id=kafka_security_group_id,
            allow_all_outbound=True,
        )

        # Create Flink security group
        self.flink_security_group = FlinkFactory.create_flink_security_group(
            scope=self,
            id="FlinkSecurityGroup",
            vpc=self.vpc,
        )

        # Allow inbound traffic from Flink to MSK
        kafka_security_group.connections.allow_from(
            self.flink_security_group, ec2.Port.tcp(9098), "Allow flink to MSK"
        )

        # Create Flink log group
        self.flink_log_group = FlinkFactory.create_flink_log_group(
            scope=self,
            id="FlinkLogGroup",
            log_group_name="/aws/kinesis-analytics/demo-flink-app-cdk",
        )

        # Create Flink role with MSK permissions
        self.flink_role = FlinkFactory.create_flink_role(
            scope=self,
            id="FlinkRole",
            account_id=self.account,
            region=self.region,
            application_name=variables["flink"]["application_name"],
            msk_cluster_arn=self.msk_cluster_arn,
        )

        # Grant permissions to write logs
        self.flink_log_group.grant_write(self.flink_role)

        # Create Flink application
        self.flink_app = FlinkFactory.create_flink_application(
            scope=self,
            id="FlinkApplication",
            application_name=variables["flink"]["application_name"],
            artifact_bucket=self.artifact_bucket,
            jar_file_name=variables["flink"]["jar_file_name"],
            log_group=self.flink_log_group,
            role=self.flink_role,
            vpc=self.vpc,
            security_groups=[self.flink_security_group] if self.msk_cluster_arn else None,
            bootstrap_brokers=self.msk_bootstrap_brokers,
            input_topic=variables["msk"]["topics"]["input_topic"],
            output_topic=variables["msk"]["topics"]["output_topic"],
        )

        # Grant S3 bucket permissions
        FlinkFactory.grant_bucket_permissions(
            flink_app=self.flink_app,
            buckets=[self.output_bucket, self.artifact_bucket],
        )

        # Grant DynamoDB permissions if provided
        if lifetime_batch_table:
            FlinkFactory.grant_dynamodb_permissions(
                role=self.flink_role,
                tables=[lifetime_batch_table],
            )

        # Output Flink information
        FlinkFactory.output_flink_info(
            scope=self,
            flink_app=self.flink_app,
            log_group=self.flink_log_group,
        )

        #######################################################################
        ######################### CDK Nag Suppression #########################
        #######################################################################
        NagSuppressionHelper.suppress_flink_role(
            scope=self,
            resources=[self.flink_role],
        )
