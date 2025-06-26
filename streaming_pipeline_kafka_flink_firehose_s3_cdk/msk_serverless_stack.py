## Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
## SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
## Licensed under the Amazon Software License  https://aws.amazon.com/asl/

from aws_cdk import (
    RemovalPolicy,
    Stack,
    Duration,
    aws_lambda as _lambda,
    aws_iam as iam,
    aws_ec2 as ec2,
    aws_lambda_python_alpha as _alambda,
    aws_events as events,
    aws_events_targets as targets,
    CfnOutput,
    CustomResource,
    custom_resources as cr,
)
from constructs import Construct
import json

# Import helper modules
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.helper import get_topic_name, get_group_name
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.vpc_helpers import VPCFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.security_group_helpers import SecurityGroupFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.s3_helpers import S3Factory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.ec2_helpers import EC2Factory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.msk_helpers import MSKFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.lambda_helpers import LambdaFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.iam_helpers import MSKPolicyFactory
from streaming_pipeline_kafka_flink_firehose_s3_cdk.stack_helpers.nag_helpers import NagSuppressionHelper

class MSKServerlessStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Load configuration from project_config.json
        with open("project_config.json", "r") as file:
            variables = json.load(file)

        # Get stack name from config
        stack_name = variables["stacks"]["msk_serverless_stack_name"]
        cluster_id = variables["msk"]["cluster_id"]
        cluster_name = variables["msk"]["cluster_name"]
        input_topic_name = variables["msk"]["topics"]["input_topic"]
        output_topic_name = variables["msk"]["topics"]["output_topic"]

        # Create VPC
        vpc = VPCFactory.create_vpc_with_flow_logs(
            scope=self,
            id="DemoVPC",
            cidr_range=variables["vpc"]["cidr_range"],
            cidr_mask=variables["vpc"]["cidr_mask"],
        )

        # Create Kafka security group
        kafka_security_group = SecurityGroupFactory.create_kafka_security_group(
            scope=self,
            id="KafkaSecurityGroup",
            vpc=vpc,
        )

        # Export the Kafka security group ID
        CfnOutput(
            self,
            "KafkaSecurityGroupIdOutput",
            value=kafka_security_group.security_group_id,
            description="MSK serverless demo kafka client security group ID",
            export_name="KafkaSecurityGroupId",
        )

        # Create MSK Serverless cluster
        kafka_cluster = MSKFactory.create_serverless_cluster(
            scope=self,
            id=cluster_id,
            cluster_name=cluster_name,
            vpc=vpc,
            security_group=kafka_security_group,
        )
        kafka_cluster_arn = kafka_cluster.attr_arn

        # Create MSK cluster policy
        cfn_cluster_policy = MSKFactory.create_cluster_policy(
            scope=self,
            id="MSKClusterPolicy",
            cluster_arn=kafka_cluster_arn,
        )

        # Output MSK cluster information
        MSKFactory.output_cluster_info(
            scope=self,
            cluster_arn=kafka_cluster_arn,
            cluster_name=cluster_name,
        )

        # Save these as class properties so we can reference them from other stacks
        self.vpc = vpc
        self.kafka_cluster_arn = kafka_cluster_arn
        self.kafka_security_group = kafka_security_group

        # Create bastion host security group
        kafka_bastion_host_security_group = SecurityGroupFactory.create_bastion_host_security_group(
            scope=self,
            id=cluster_name + "BastionHostSecurityGroup",
            vpc=vpc,
            description="kafka bastion host security group",
        )

        # Create bastion host instance
        kafka_bastion_host_instance = EC2Factory.create_bastion_host(
            scope=self,
            id=f"{cluster_name}BastionHostInstance",
            vpc=vpc,
            security_group=kafka_bastion_host_security_group,
            instance_type=variables["bastion_host"]["instance_type"],
        )

        # Add Kafka client user data to bastion host
        EC2Factory.add_kafka_client_user_data(
            instance=kafka_bastion_host_instance,
            kafka_cluster_arn=kafka_cluster_arn,
            region=self.region,
        )

        # Create a CloudFormation output to export the bastion host instance ID
        CfnOutput(
            self,
            "bastionoutput",
            value=kafka_bastion_host_instance.instance_id,
            description="Bastion host EC2 Instance ID",
            export_name=f"{cluster_name}BastionHostEc2ID",
        )

        # Add the required managed policies and IAM policy statements to the bastion host instance
        # Note: AmazonSSMManagedInstanceCore is already added in EC2Factory.create_bastion_host()
        # This is added for testing purpose, in production this needs to be more granular.
        kafka_bastion_host_instance.role.add_managed_policy(
            iam.ManagedPolicy.from_aws_managed_policy_name("AmazonS3FullAccess")
        )
        kafka_bastion_host_instance.add_to_role_policy(
            MSKPolicyFactory.get_cluster_access_policy(kafka_cluster_arn)
        )
        kafka_bastion_host_instance.add_to_role_policy(
            MSKPolicyFactory.get_topic_admin_policy(kafka_cluster_arn)
        )
        kafka_bastion_host_instance.add_to_role_policy(
            MSKPolicyFactory.get_group_access_policy(kafka_cluster_arn)
        )

        kafka_security_group.connections.allow_from(
            other=kafka_bastion_host_security_group.connections, port_range=ec2.Port.tcp(9098)
        )

        # Create S3 buckets
        self.access_logs_bucket = S3Factory.create_access_logs_bucket(
            scope=self,
            id="AccessLogsBucket",
        )
        self.access_logs_bucket = self.access_logs_bucket

        self.artifact_bucket = S3Factory.create_secure_bucket(
            scope=self,
            id="ArtifactBucket",
            bucket_name=variables["flink"]["artifact_bucket_name"],
            access_logs_bucket=self.access_logs_bucket,
        )

        self.output_bucket = S3Factory.create_secure_bucket(
            scope=self,
            id="OutputBucket",
            access_logs_bucket=self.access_logs_bucket,
        )

        self.firehose_bucket = S3Factory.create_secure_bucket(
            scope=self,
            id="FirehoseBucket",
            access_logs_bucket=self.access_logs_bucket,
        )

        # Create Kafka Lambda layer
        kafka_layer = _alambda.PythonLayerVersion(
            self,
            "kafka-layer",
            entry="./lambda_layer/kafka_layer/",
            compatible_runtimes=[_lambda.Runtime.PYTHON_3_12],
            compatible_architectures=[_lambda.Architecture.ARM_64],
        )

        # Create Lambda security group
        kafka_lambda_security_group = SecurityGroupFactory.create_lambda_security_group(
            scope=self,
            id="LambdaSecurityGroup",
            vpc=vpc,
            description="kafka lambda security group",
        )

        # Export the Lambda Security group ID
        CfnOutput(
            self,
            "LambdaSecurityGroupIdOutput",
            value=kafka_lambda_security_group.security_group_id,
            description="Lambda security group ID",
            export_name="LambdaSecurityGroupId",
        )

        # Create topic creation Lambda
        create_topic_lambda = LambdaFactory.create_topic_admin_lambda(
            scope=self,
            id="KafkaTopicCreateFunction",
            code_path="lambda/create_topic_lambda",
            vpc=vpc,
            security_group=kafka_lambda_security_group,
            layers=[kafka_layer],
            kafka_cluster_arn=kafka_cluster_arn,
            input_topic_name=input_topic_name,
            output_topic_name=output_topic_name,
        )

        # Create producer Lambda
        producer_lambda = LambdaFactory.create_producer_lambda(
            scope=self,
            id="KafkaProducerFunction",
            code_path="lambda/producer_lambda",
            vpc=vpc,
            security_group=kafka_lambda_security_group,
            layers=[kafka_layer],
            kafka_cluster_arn=kafka_cluster_arn,
            topic_name=input_topic_name,
        )

        # Allow Lambda to communicate with MSK
        kafka_security_group.connections.allow_from(
            other=kafka_lambda_security_group.connections, port_range=ec2.Port.tcp(9098)
        )

        # Create custom resource provider for topic creation
        topic_creation_provider = cr.Provider(
            self,
            "TopicCreationProvider",
            on_event_handler=create_topic_lambda,
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS),
            security_groups=[kafka_lambda_security_group],
        )

        # Create custom resource to trigger topic creation after MSK cluster is ready
        topic_creation_resource = CustomResource(
            self,
            "KafkaTopicCreation",
            service_token=topic_creation_provider.service_token,
        )

        # Ensure topics are created after the MSK cluster and policy are ready
        topic_creation_resource.node.add_dependency(kafka_cluster)
        topic_creation_resource.node.add_dependency(cfn_cluster_policy)
        
        # Get the bootstrap brokers from the custom resource
        self.msk_bootstrap_brokers = topic_creation_resource.get_att_string("BootstrapBrokers")

        # Output the bootstrap brokers for reference
        CfnOutput(
            self,
            "BootstrapBrokersOutput",
            value=self.msk_bootstrap_brokers,
            description="MSK Serverless bootstrap brokers",
            export_name="MSKBootstrapBrokers",
        )
        
        # Output topic creation status
        CfnOutput(
            self,
            "TopicCreationStatus",
            value="Topics will be created after MSK cluster deployment",
            description="Kafka topics creation status",
            export_name="KafkaTopicsCreationStatus",
        )
        
        # Export topic names for reference
        CfnOutput(
            self,
            "KafkaTopicsOutput",
            value=f"{input_topic_name},{output_topic_name}",
            description="Kafka topic names (input,output)",
            export_name="KafkaTopicNames",
        )

        # Create EventBridge rule to trigger producer lambda every 5 minutes
        producer_schedule_rule = events.Rule(
            self,
            "ProducerScheduleRule",
            schedule=events.Schedule.rate(Duration.minutes(1)),
            description="Trigger producer lambda every 1 minutes to send dummy messages to Kafka",
        )

        # Add the producer lambda as a target for the EventBridge rule
        producer_schedule_rule.add_target(targets.LambdaFunction(producer_lambda))

        # Output the schedule rule ARN
        CfnOutput(
            self,
            "ProducerScheduleRuleOutput",
            value=producer_schedule_rule.rule_arn,
            description="ARN of the EventBridge rule that triggers the producer lambda",
            export_name="ProducerScheduleRuleArn",
        )

        #######################################################################
        ######################### CDK Nag Suppression #########################
        #######################################################################
        NagSuppressionHelper.suppress_lambda_role_policies(
            scope=self,
            resources=[kafka_bastion_host_instance.role, create_topic_lambda.role],
        )

        NagSuppressionHelper.suppress_lambda_runtime(
            scope=self,
            resources=[create_topic_lambda],
        )

        NagSuppressionHelper.suppress_lambda_role_policies(
            scope=self,
            resources=[producer_lambda],
        )

        NagSuppressionHelper.suppress_lambda_runtime(
            scope=self,
            resources=[producer_lambda],
        )

        NagSuppressionHelper.suppress_ec2_instance(
            scope=self,
            resources=[kafka_bastion_host_instance],
        )

        NagSuppressionHelper.suppress_custom_resource_provider(
            scope=self,
            path_prefix=f"/{stack_name}",
        )

        NagSuppressionHelper.suppress_s3_access_logs_bucket(
            scope=self,
            resources=[self.access_logs_bucket],
        )
