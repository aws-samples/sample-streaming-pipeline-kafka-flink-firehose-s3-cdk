## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

from aws_cdk import (
    Stack,
    aws_ec2 as ec2,
)
import aws_cdk as cdk
from constructs import Construct
import json

# Import helper modules
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.s3_helpers import S3Factory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.sm_feature_store_helpers import SageMakerFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.nag_helpers import NagSuppressionHelper


class SMFeatureStoreStack(Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        msk_stack: cdk.Stack,
        **kwargs
    ):
        super().__init__(scope, construct_id, **kwargs)

        # Load configuration from project_config.json
        with open("project_config.json", "r") as file:
            variables = json.load(file)

        # Extract resources from the MSK stack
        self.vpc = msk_stack.vpc
        msk_cluster_arn = msk_stack.kafka_cluster_arn
        
        # Extract configuration variables
        feature_group_name = variables["feature_store"]["feature_group_name"]
        output_topic_name = variables["msk"]["topics"]["output_topic"]
        consumer_group_id = variables["feature_store"]["lambda"]["consumer_group_id"]
        batch_size = variables["feature_store"]["lambda"]["function_event_source_batch_size"]

        # Import the Lambda security group using CloudFormation export
        lambda_security_group_id = cdk.Fn.import_value("LambdaSecurityGroupId")
        lambda_security_group = ec2.SecurityGroup.from_security_group_id(
            self,
            "ImportedLambdaSG",
            security_group_id=lambda_security_group_id,
            allow_all_outbound=True,
        )

        # Create Feature Store S3 bucket
        sm_offline_feature_store_bucket = S3Factory.create_secure_bucket(
            scope=self,
            id="SMFeatureStoreBucket",
            access_logs_bucket=msk_stack.access_logs_bucket,
        )

        # Create KMS key for Feature Store encryption
        feature_store_key = SageMakerFactory.create_feature_store_kms_key(
            scope=self,
            id="FeatureStoreKey",
            description="KMS key for SageMaker Feature Store encryption"
        )

        # Create IAM role for Feature Store
        feature_store_role = SageMakerFactory.create_feature_store_role(
            scope=self,
            id="FeatureStoreRole",
            feature_store_bucket=sm_offline_feature_store_bucket,
            feature_store_key=feature_store_key,
            feature_group_name=feature_group_name,
            partition=self.partition,
            region=self.region,
            account=self.account,
        )

        # Create Feature Group
        sm_feature_group = SageMakerFactory.create_feature_group(
            scope=self,
            id="SMFeatureGroup",
            feature_group_name=feature_group_name,
            feature_store_bucket=sm_offline_feature_store_bucket,
            feature_store_key=feature_store_key,
            feature_store_role=feature_store_role,
        )

        # Create Feature Store Lambda function
        feature_store_lambda = SageMakerFactory.create_feature_store_lambda(
            scope=self,
            id="FeatureStoreLambda",
            vpc=self.vpc,
            security_group=lambda_security_group,
            feature_group_name=feature_group_name,
            msk_cluster_arn=msk_cluster_arn,
            output_topic=output_topic_name,
            consumer_group_id=consumer_group_id,
            batch_size=batch_size,
            feature_store_key=feature_store_key,
            partition=self.partition,
            region=self.region,
            account=self.account,
        )

        # Output Feature Store information
        SageMakerFactory.output_feature_store_info(
            scope=self,
            feature_store_bucket=sm_offline_feature_store_bucket,
            feature_group_name=feature_group_name,
            feature_store_lambda=feature_store_lambda,
        )

        #######################################################################
        ######################### CDK Nag Suppression #########################
        #######################################################################
        NagSuppressionHelper.suppress_lambda_role_policies(
            scope=self,
            resources=[feature_store_role, feature_store_lambda.role],
        )

        NagSuppressionHelper.suppress_lambda_runtime(
            scope=self,
            resources=[feature_store_lambda],
        )
