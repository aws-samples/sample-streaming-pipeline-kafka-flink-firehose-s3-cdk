#!/usr/bin/env python3
## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

import json
import os
import cdk_nag
from aws_cdk import Aspects

import aws_cdk as cdk

from streaming_pipeline_kafka_flink_firehose_s3_cdk.msk_serverless_stack import MSKServerlessStack
from streaming_pipeline_kafka_flink_firehose_s3_cdk.firehose_to_s3_stack import FirehoseToS3Stack
from streaming_pipeline_kafka_flink_firehose_s3_cdk.sm_feature_store_stack import SMFeatureStoreStack
from streaming_pipeline_kafka_flink_firehose_s3_cdk.flink_stack import FlinkStack

with open("project_config.json", "r") as file:
    variables = json.load(file)

app = cdk.App()

env = cdk.Environment(
    account=app.node.try_get_context("account") or os.environ.get("CDK_DEFAULT_ACCOUNT"),
    region=app.node.try_get_context("region") or os.environ.get("CDK_DEFAULT_REGION"),
)

msk_serverless_stack = MSKServerlessStack(
    app,
    variables["stacks"]["msk_serverless_stack_name"],
    env=env
)

firehose_to_s3_stack = FirehoseToS3Stack(
    app,
    variables["stacks"]["firehose_to_s3_stack_name"],
    msk_stack=msk_serverless_stack,
    env=env
)
firehose_to_s3_stack.add_dependency(msk_serverless_stack)

sm_feature_store_stack = SMFeatureStoreStack(
    app,
    variables["stacks"]["sm_feature_store_stack_name"],
    msk_stack=msk_serverless_stack,
    env=env
)
sm_feature_store_stack.add_dependency(msk_serverless_stack)

flink_stack = FlinkStack(
    app,
    construct_id=variables["stacks"]["flink_stack_name"],
    msk_stack=msk_serverless_stack,
    env=env
)
flink_stack.add_dependency(msk_serverless_stack)

Aspects.of(app).add(cdk_nag.AwsSolutionsChecks(reports=True, verbose=True))

app.synth()
