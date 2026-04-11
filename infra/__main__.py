import base64
import json
from pathlib import Path
from typing import Dict

import pulumi
import pulumi_aws as aws


config = pulumi.Config()
project = pulumi.get_project()
stack = pulumi.get_stack()
name_prefix = f"{project}-{stack}"
default_tags = {
    "Project": project,
    "Stack": stack,
    "ManagedBy": "Pulumi",
    "Architecture": "DataTransferHub",
}


def tags(name: str, extra: Dict[str, str] | None = None) -> Dict[str, str]:
    merged = {**default_tags, "Name": name}
    if extra:
        merged.update(extra)
    return merged


def bucket_with_controls(resource_name: str, purpose: str) -> aws.s3.BucketV2:
    bucket = aws.s3.BucketV2(
        resource_name,
        force_destroy=False,
        tags=tags(f"{name_prefix}-{purpose}", {"Purpose": purpose}),
    )

    aws.s3.BucketOwnershipControls(
        f"{resource_name}-ownership",
        bucket=bucket.id,
        rule=aws.s3.BucketOwnershipControlsRuleArgs(
            object_ownership="BucketOwnerEnforced",
        ),
    )

    aws.s3.BucketPublicAccessBlock(
        f"{resource_name}-public-access",
        bucket=bucket.id,
        block_public_acls=True,
        block_public_policy=True,
        ignore_public_acls=True,
        restrict_public_buckets=True,
    )

    aws.s3.BucketVersioningV2(
        f"{resource_name}-versioning",
        bucket=bucket.id,
        versioning_configuration=aws.s3.BucketVersioningV2VersioningConfigurationArgs(
            status="Enabled",
        ),
    )

    aws.s3.BucketServerSideEncryptionConfigurationV2(
        f"{resource_name}-encryption",
        bucket=bucket.id,
        rules=[
            aws.s3.BucketServerSideEncryptionConfigurationV2RuleArgs(
                apply_server_side_encryption_by_default=aws.s3.BucketServerSideEncryptionConfigurationV2RuleApplyServerSideEncryptionByDefaultArgs(
                    sse_algorithm="AES256",
                ),
            )
        ],
    )

    return bucket


worker_instance_type = config.get("workerInstanceType") or "t3.medium"
worker_max_size = config.get_int("workerMaxSize") or 4
ami_id = config.require("amiId")
alert_email = config.require("alertEmail")
scheduler_expression = config.get("schedulerExpression") or "rate(1 hour)"
create_secret = config.get_bool("createSecret")
secret_arn = config.get("secretArn")

if create_secret is False and not secret_arn:
    raise ValueError("`secretArn` must be configured when `createSecret` is false.")

default_vpc = aws.ec2.get_vpc(default=True)
default_subnets = aws.ec2.get_subnets(
    filters=[aws.ec2.GetSubnetsFilterArgs(name="vpc-id", values=[default_vpc.id])]
)

source_bucket = bucket_with_controls("source-bucket", "source")
destination_bucket = bucket_with_controls("destination-bucket", "destination")

aws.s3.BucketLifecycleConfigurationV2(
    "source-bucket-lifecycle",
    bucket=source_bucket.id,
    rules=[
        aws.s3.BucketLifecycleConfigurationV2RuleArgs(
            id="abort-multipart-uploads",
            status="Enabled",
            abort_incomplete_multipart_upload=aws.s3.BucketLifecycleConfigurationV2RuleAbortIncompleteMultipartUploadArgs(
                days_after_initiation=7,
            ),
            noncurrent_version_expiration=aws.s3.BucketLifecycleConfigurationV2RuleNoncurrentVersionExpirationArgs(
                noncurrent_days=30,
            ),
        )
    ],
)

aws.s3.BucketLifecycleConfigurationV2(
    "destination-bucket-lifecycle",
    bucket=destination_bucket.id,
    rules=[
        aws.s3.BucketLifecycleConfigurationV2RuleArgs(
            id="abort-multipart-uploads",
            status="Enabled",
            abort_incomplete_multipart_upload=aws.s3.BucketLifecycleConfigurationV2RuleAbortIncompleteMultipartUploadArgs(
                days_after_initiation=7,
            ),
        )
    ],
)

aws.s3.BucketNotification(
    "source-bucket-notification",
    bucket=source_bucket.id,
    eventbridge=True,
)

transfer_table = aws.dynamodb.Table(
    "transfer-table",
    billing_mode="PAY_PER_REQUEST",
    hash_key="objectKey",
    attributes=[aws.dynamodb.TableAttributeArgs(name="objectKey", type="S")],
    point_in_time_recovery=aws.dynamodb.TablePointInTimeRecoveryArgs(enabled=True),
    server_side_encryption=aws.dynamodb.TableServerSideEncryptionArgs(enabled=True),
    tags=tags(f"{name_prefix}-transfer-table", {"Purpose": "transfer-tracking"}),
)

failure_topic = aws.sns.Topic(
    "failure-topic",
    kms_master_key_id="alias/aws/sns",
    tags=tags(f"{name_prefix}-failure-topic", {"Purpose": "notifications"}),
)

aws.sns.TopicSubscription(
    "failure-topic-email",
    topic=failure_topic.arn,
    protocol="email",
    endpoint=alert_email,
)

dlq = aws.sqs.Queue(
    "transfer-dlq",
    message_retention_seconds=1209600,
    sqs_managed_sse_enabled=True,
    tags=tags(f"{name_prefix}-dlq", {"Purpose": "dead-letter"}),
)

transfer_queue = aws.sqs.Queue(
    "transfer-queue",
    visibility_timeout_seconds=300,
    message_retention_seconds=345600,
    receive_wait_time_seconds=20,
    sqs_managed_sse_enabled=True,
    redrive_policy=dlq.arn.apply(
        lambda arn: json.dumps(
            {
                "deadLetterTargetArn": arn,
                "maxReceiveCount": 5,
            }
        )
    ),
    tags=tags(f"{name_prefix}-transfer-queue", {"Purpose": "transfer-work"}),
)

aws.cloudwatch.MetricAlarm(
    "dlq-alarm",
    alarm_description="Fires when the data-transfer DLQ receives at least one message.",
    namespace="AWS/SQS",
    metric_name="ApproximateNumberOfMessagesVisible",
    statistic="Maximum",
    period=60,
    evaluation_periods=1,
    threshold=1,
    comparison_operator="GreaterThanOrEqualToThreshold",
    dimensions={"QueueName": dlq.name},
    alarm_actions=[failure_topic.arn],
    ok_actions=[failure_topic.arn],
    treat_missing_data="notBreaching",
    tags=tags(f"{name_prefix}-dlq-alarm", {"Purpose": "failure-alerting"}),
)

if create_secret is False:
    transfer_secret_arn = pulumi.Output.from_input(secret_arn)
else:
    transfer_secret = aws.secretsmanager.Secret(
        "transfer-secret",
        description="Placeholder credentials/configuration for the data transfer workers.",
        recovery_window_in_days=7,
        tags=tags(f"{name_prefix}-transfer-secret", {"Purpose": "worker-config"}),
    )
    aws.secretsmanager.SecretVersion(
        "transfer-secret-version",
        secret_id=transfer_secret.id,
        secret_string=json.dumps(
            {
                "sourcePrefix": "landing/",
                "destinationPrefix": "replicated/",
                "notes": "Replace placeholder values with production transfer credentials if needed.",
            }
        ),
    )
    transfer_secret_arn = transfer_secret.arn

lambda_role = aws.iam.Role(
    "scheduler-lambda-role",
    assume_role_policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": "lambda.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }
            ],
        }
    ),
    tags=tags(f"{name_prefix}-scheduler-lambda-role", {"Purpose": "lambda"}),
)

aws.iam.RolePolicyAttachment(
    "scheduler-lambda-basic-exec",
    role=lambda_role.name,
    policy_arn="arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole",
)

lambda_policy = aws.iam.RolePolicy(
    "scheduler-lambda-policy",
    role=lambda_role.id,
    policy=pulumi.Output.all(
        source_bucket.arn,
        transfer_queue.arn,
        transfer_table.arn,
    ).apply(
        lambda args: json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Sid": "ReadSourceInventory",
                        "Effect": "Allow",
                        "Action": ["s3:ListBucket"],
                        "Resource": [args[0]],
                    },
                    {
                        "Sid": "PublishWorkItems",
                        "Effect": "Allow",
                        "Action": ["sqs:SendMessage", "sqs:GetQueueAttributes"],
                        "Resource": [args[1]],
                    },
                    {
                        "Sid": "TrackTransfers",
                        "Effect": "Allow",
                        "Action": [
                            "dynamodb:GetItem",
                            "dynamodb:PutItem",
                            "dynamodb:UpdateItem",
                        ],
                        "Resource": [args[2]],
                    },
                    {
                        "Sid": "StartStateMachine",
                        "Effect": "Allow",
                        "Action": ["states:StartExecution"],
                        "Resource": ["*"],
                    },
                ],
            }
        )
    ),
)

worker_role = aws.iam.Role(
    "worker-role",
    assume_role_policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": "ec2.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }
            ],
        }
    ),
    tags=tags(f"{name_prefix}-worker-role", {"Purpose": "worker"}),
)

aws.iam.RolePolicyAttachment(
    "worker-ssm-core",
    role=worker_role.name,
    policy_arn="arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
)

worker_policy = aws.iam.RolePolicy(
    "worker-inline-policy",
    role=worker_role.id,
    policy=pulumi.Output.all(
        source_bucket.arn,
        destination_bucket.arn,
        transfer_queue.arn,
        transfer_table.arn,
        transfer_secret_arn,
    ).apply(
        lambda args: json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Sid": "ConsumeQueue",
                        "Effect": "Allow",
                        "Action": [
                            "sqs:ReceiveMessage",
                            "sqs:DeleteMessage",
                            "sqs:ChangeMessageVisibility",
                            "sqs:GetQueueAttributes",
                        ],
                        "Resource": [args[2]],
                    },
                    {
                        "Sid": "ReadSourceData",
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:ListBucket"],
                        "Resource": [args[0], f"{args[0]}/*"],
                    },
                    {
                        "Sid": "WriteDestinationData",
                        "Effect": "Allow",
                        "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
                        "Resource": [f"{args[1]}/*"],
                    },
                    {
                        "Sid": "UpdateTransferState",
                        "Effect": "Allow",
                        "Action": ["dynamodb:UpdateItem", "dynamodb:PutItem"],
                        "Resource": [args[3]],
                    },
                    {
                        "Sid": "ReadTransferSecret",
                        "Effect": "Allow",
                        "Action": ["secretsmanager:GetSecretValue"],
                        "Resource": [args[4]],
                    },
                ],
            }
        )
    ),
)

worker_profile = aws.iam.InstanceProfile(
    "worker-instance-profile",
    role=worker_role.name,
    tags=tags(f"{name_prefix}-worker-instance-profile", {"Purpose": "worker"}),
)

state_machine_role = aws.iam.Role(
    "state-machine-role",
    assume_role_policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": "states.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }
            ],
        }
    ),
    tags=tags(f"{name_prefix}-state-machine-role", {"Purpose": "orchestration"}),
)

aws.iam.RolePolicy(
    "state-machine-policy",
    role=state_machine_role.id,
    policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "autoscaling:UpdateAutoScalingGroup",
                        "autoscaling:DescribeAutoScalingGroups",
                        "logs:CreateLogDelivery",
                        "logs:GetLogDelivery",
                        "logs:UpdateLogDelivery",
                        "logs:DeleteLogDelivery",
                        "logs:ListLogDeliveries",
                        "logs:PutResourcePolicy",
                        "logs:DescribeResourcePolicies",
                        "logs:DescribeLogGroups",
                    ],
                    "Resource": "*",
                }
            ],
        }
    ),
)

worker_security_group = aws.ec2.SecurityGroup(
    "worker-security-group",
    vpc_id=default_vpc.id,
    description="Security group for data transfer workers.",
    egress=[
        aws.ec2.SecurityGroupEgressArgs(
            protocol="-1",
            from_port=0,
            to_port=0,
            cidr_blocks=["0.0.0.0/0"],
        )
    ],
    ingress=[],
    tags=tags(f"{name_prefix}-worker-sg", {"Purpose": "worker"}),
)

worker_script = (Path(__file__).parent / "runtime" / "worker.py").read_text(encoding="utf-8")


def render_user_data(args: list[str]) -> str:
    (
        queue_url,
        source_bucket_name,
        destination_bucket_name,
        table_name,
        secret_arn_value,
        region_name,
    ) = args
    user_data = f"""#!/bin/bash
set -euxo pipefail

dnf install -y python3 python3-pip
python3 -m pip install --upgrade boto3

install -d -m 0755 /opt/data-transfer-hub
cat > /opt/data-transfer-hub/worker.py <<'PYEOF'
{worker_script}
PYEOF

cat > /etc/data-transfer-hub.env <<'EOF'
QUEUE_URL={queue_url}
SOURCE_BUCKET={source_bucket_name}
DESTINATION_BUCKET={destination_bucket_name}
TABLE_NAME={table_name}
SECRET_ARN={secret_arn_value}
AWS_REGION={region_name}
POLL_SECONDS=20
EOF

cat > /etc/systemd/system/data-transfer-worker.service <<'EOF'
[Unit]
Description=Data Transfer Hub worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=/etc/data-transfer-hub.env
ExecStart=/usr/bin/python3 /opt/data-transfer-hub/worker.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now data-transfer-worker.service
"""
    return base64.b64encode(user_data.encode("utf-8")).decode("utf-8")


launch_template = aws.ec2.LaunchTemplate(
    "worker-launch-template",
    image_id=ami_id,
    instance_type=worker_instance_type,
    update_default_version=True,
    vpc_security_group_ids=[worker_security_group.id],
    iam_instance_profile=aws.ec2.LaunchTemplateIamInstanceProfileArgs(
        arn=worker_profile.arn,
    ),
    user_data=pulumi.Output.all(
        transfer_queue.url,
        source_bucket.bucket,
        destination_bucket.bucket,
        transfer_table.name,
        transfer_secret_arn,
        aws.get_region().name,
    ).apply(render_user_data),
    metadata_options=aws.ec2.LaunchTemplateMetadataOptionsArgs(
        http_endpoint="enabled",
        http_tokens="required",
        http_put_response_hop_limit=2,
        instance_metadata_tags="enabled",
    ),
    monitoring=aws.ec2.LaunchTemplateMonitoringArgs(enabled=True),
    tag_specifications=[
        aws.ec2.LaunchTemplateTagSpecificationArgs(
            resource_type="instance",
            tags=tags(f"{name_prefix}-worker-instance", {"Role": "transfer-worker"}),
        )
    ],
    tags=tags(f"{name_prefix}-worker-lt", {"Purpose": "worker"}),
)

worker_asg = aws.autoscaling.Group(
    "worker-asg",
    max_size=worker_max_size,
    min_size=0,
    desired_capacity=0,
    vpc_zone_identifiers=default_subnets.ids,
    health_check_type="EC2",
    health_check_grace_period=180,
    launch_template=aws.autoscaling.GroupLaunchTemplateArgs(
        id=launch_template.id,
        version="$Latest",
    ),
    termination_policies=["OldestInstance"],
    tags=[
        aws.autoscaling.GroupTagArgs(
            key=key,
            value=value,
            propagate_at_launch=True,
        )
        for key, value in tags(f"{name_prefix}-worker-asg", {"Purpose": "worker-asg"}).items()
    ],
)

state_machine_log_group = aws.cloudwatch.LogGroup(
    "state-machine-log-group",
    retention_in_days=30,
    tags=tags(f"{name_prefix}-state-machine-logs", {"Purpose": "orchestration"}),
)

state_machine_definition = pulumi.Output.all(worker_asg.name).apply(
    lambda args: json.dumps(
        {
            "Comment": "Scales the transfer worker ASG based on queue backlog.",
            "StartAt": "ScaleWorkers",
            "States": {
                "ScaleWorkers": {
                    "Type": "Task",
                    "Resource": "arn:aws:states:::aws-sdk:autoscaling:updateAutoScalingGroup",
                    "Parameters": {
                        "AutoScalingGroupName": args[0],
                        "DesiredCapacity.$": "$.desiredCapacity",
                    },
                    "Next": "WaitForCapacity",
                },
                "WaitForCapacity": {
                    "Type": "Wait",
                    "Seconds": 30,
                    "Next": "DescribeWorkers",
                },
                "DescribeWorkers": {
                    "Type": "Task",
                    "Resource": "arn:aws:states:::aws-sdk:autoscaling:describeAutoScalingGroups",
                    "Parameters": {
                        "AutoScalingGroupNames": [args[0]],
                    },
                    "End": True,
                },
            },
        }
    )
)

state_machine = aws.sfn.StateMachine(
    "transfer-state-machine",
    role_arn=state_machine_role.arn,
    definition=state_machine_definition,
    logging_configuration=aws.sfn.StateMachineLoggingConfigurationArgs(
        include_execution_data=True,
        level="ALL",
        log_destination=state_machine_log_group.arn.apply(lambda arn: f"{arn}:*"),
    ),
    tags=tags(f"{name_prefix}-transfer-state-machine", {"Purpose": "orchestration"}),
)

lambda_code_path = Path(__file__).parent / "lambda_src"
scheduler_lambda = aws.lambda_.Function(
    "scheduler-lambda",
    role=lambda_role.arn,
    runtime="python3.11",
    handler="scheduler.handler",
    timeout=300,
    memory_size=512,
    code=pulumi.AssetArchive(
        {
            "scheduler.py": pulumi.FileAsset(str(lambda_code_path / "scheduler.py")),
        }
    ),
    environment=aws.lambda_.FunctionEnvironmentArgs(
        variables={
            "SOURCE_BUCKET": source_bucket.bucket,
            "QUEUE_URL": transfer_queue.url,
            "TABLE_NAME": transfer_table.name,
            "STATE_MACHINE_ARN": state_machine.id,
            "WORKER_MAX_SIZE": str(worker_max_size),
        }
    ),
    tags=tags(f"{name_prefix}-scheduler-lambda", {"Purpose": "scheduler"}),
)

schedule_rule = aws.cloudwatch.EventRule(
    "scheduler-rule",
    schedule_expression=scheduler_expression,
    description="Triggers the data transfer scheduler on a fixed cadence.",
    tags=tags(f"{name_prefix}-scheduler-rule", {"Purpose": "schedule"}),
)

aws.cloudwatch.EventTarget(
    "scheduler-target",
    rule=schedule_rule.name,
    arn=scheduler_lambda.arn,
)

aws.lambda_.Permission(
    "scheduler-permission",
    action="lambda:InvokeFunction",
    function=scheduler_lambda.name,
    principal="events.amazonaws.com",
    source_arn=schedule_rule.arn,
)

source_event_rule = aws.cloudwatch.EventRule(
    "source-object-created-rule",
    description="Invokes the scheduler when new objects arrive in the source bucket.",
    event_pattern=source_bucket.bucket.apply(
        lambda bucket_name: json.dumps(
            {
                "source": ["aws.s3"],
                "detail-type": ["Object Created"],
                "detail": {"bucket": {"name": [bucket_name]}},
            }
        )
    ),
    tags=tags(f"{name_prefix}-source-event-rule", {"Purpose": "s3-events"}),
)

aws.cloudwatch.EventTarget(
    "source-object-created-target",
    rule=source_event_rule.name,
    arn=scheduler_lambda.arn,
)

aws.lambda_.Permission(
    "source-object-created-permission",
    action="lambda:InvokeFunction",
    function=scheduler_lambda.name,
    principal="events.amazonaws.com",
    source_arn=source_event_rule.arn,
)

seed_dir = Path(__file__).parent / "sample-data"
seeded_objects: list[aws.s3.BucketObjectv2] = []
for file_path in sorted(seed_dir.rglob("*")):
    if file_path.is_file():
        key = f"landing/{file_path.relative_to(seed_dir).as_posix()}"
        seeded_objects.append(
            aws.s3.BucketObjectv2(
                f"seed-{file_path.stem}-{len(seeded_objects)}",
                bucket=source_bucket.id,
                key=key,
                source=pulumi.FileAsset(str(file_path)),
                content_type="application/octet-stream",
            )
        )

pulumi.export("sourceBucketName", source_bucket.bucket)
pulumi.export("destinationBucketName", destination_bucket.bucket)
pulumi.export("transferQueueUrl", transfer_queue.url)
pulumi.export("transferDlqUrl", dlq.url)
pulumi.export("transferTableName", transfer_table.name)
pulumi.export("failureTopicArn", failure_topic.arn)
pulumi.export("stateMachineArn", state_machine.id)
pulumi.export("schedulerLambdaName", scheduler_lambda.name)
pulumi.export("workerAutoScalingGroupName", worker_asg.name)
pulumi.export("seededObjectCount", len(seeded_objects))
