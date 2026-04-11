import json
import math
import os
from typing import Any

import boto3


s3 = boto3.client("s3")
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")
stepfunctions = boto3.client("stepfunctions")

SOURCE_BUCKET = os.environ["SOURCE_BUCKET"]
QUEUE_URL = os.environ["QUEUE_URL"]
TABLE_NAME = os.environ["TABLE_NAME"]
STATE_MACHINE_ARN = os.environ["STATE_MACHINE_ARN"]
WORKER_MAX_SIZE = int(os.environ.get("WORKER_MAX_SIZE", "4"))
SOURCE_PREFIX = os.environ.get("SOURCE_PREFIX", "landing/")
TRANSFER_CHUNK_SIZE = int(os.environ.get("TRANSFER_CHUNK_SIZE", "10"))

table = dynamodb.Table(TABLE_NAME)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    queued = 0
    scanned = 0

    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix=SOURCE_PREFIX):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue

            scanned += 1
            etag = obj["ETag"].strip('"')
            last_modified = obj["LastModified"].isoformat()
            existing = table.get_item(Key={"objectKey": key}).get("Item")

            should_queue = not existing or existing.get("etag") != etag or existing.get("status") == "FAILED"
            if not should_queue:
                continue

            table.put_item(
                Item={
                    "objectKey": key,
                    "etag": etag,
                    "status": "QUEUED",
                    "lastDiscoveredAt": last_modified,
                }
            )

            sqs.send_message(
                QueueUrl=QUEUE_URL,
                MessageBody=json.dumps(
                    {
                        "objectKey": key,
                        "etag": etag,
                    }
                ),
            )
            queued += 1

    desired_capacity = 0
    if queued > 0:
        desired_capacity = min(WORKER_MAX_SIZE, max(1, math.ceil(queued / TRANSFER_CHUNK_SIZE)))

    if desired_capacity >= 0:
        stepfunctions.start_execution(
            stateMachineArn=STATE_MACHINE_ARN,
            input=json.dumps(
                {
                    "desiredCapacity": desired_capacity,
                    "queued": queued,
                    "scanned": scanned,
                }
            ),
        )

    return {
        "queued": queued,
        "scanned": scanned,
        "desiredCapacity": desired_capacity,
    }
