import json
import logging
import os
import time
from typing import Any

import boto3


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("data-transfer-worker")

s3 = boto3.client("s3")
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")
secrets = boto3.client("secretsmanager")

QUEUE_URL = os.environ["QUEUE_URL"]
SOURCE_BUCKET = os.environ["SOURCE_BUCKET"]
DESTINATION_BUCKET = os.environ["DESTINATION_BUCKET"]
TABLE_NAME = os.environ["TABLE_NAME"]
SECRET_ARN = os.environ["SECRET_ARN"]
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "20"))

table = dynamodb.Table(TABLE_NAME)


def load_secret() -> dict[str, Any]:
    response = secrets.get_secret_value(SecretId=SECRET_ARN)
    raw_value = response.get("SecretString", "{}")
    return json.loads(raw_value)


def process_message(message: dict[str, Any], secret: dict[str, Any]) -> None:
    payload = json.loads(message["Body"])
    object_key = payload["objectKey"]
    destination_prefix = secret.get("destinationPrefix", "replicated/")
    destination_key = f"{destination_prefix}{object_key.split('/', 1)[-1]}"

    logger.info("Transferring %s to %s", object_key, destination_key)
    copy_source = {"Bucket": SOURCE_BUCKET, "Key": object_key}

    s3.copy_object(
        Bucket=DESTINATION_BUCKET,
        Key=destination_key,
        CopySource=copy_source,
        ServerSideEncryption="AES256",
    )

    table.update_item(
        Key={"objectKey": object_key},
        UpdateExpression="SET #status = :status, destinationKey = :destinationKey, transferredAt = :transferredAt",
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
            ":status": "TRANSFERRED",
            ":destinationKey": destination_key,
            ":transferredAt": int(time.time()),
        },
    )

    sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=message["ReceiptHandle"])
    logger.info("Transfer completed for %s", object_key)


def main() -> None:
    secret = load_secret()
    logger.info("Worker started with destination prefix %s", secret.get("destinationPrefix", "replicated/"))

    while True:
        response = sqs.receive_message(
            QueueUrl=QUEUE_URL,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=POLL_SECONDS,
            VisibilityTimeout=300,
        )
        messages = response.get("Messages", [])
        if not messages:
            continue

        for message in messages:
            try:
                process_message(message, secret)
            except Exception as exc:  # noqa: BLE001
                payload = json.loads(message["Body"])
                object_key = payload.get("objectKey", "unknown")
                logger.exception("Transfer failed for %s: %s", object_key, exc)
                table.update_item(
                    Key={"objectKey": object_key},
                    UpdateExpression="SET #status = :status, failureReason = :failureReason, failedAt = :failedAt",
                    ExpressionAttributeNames={"#status": "status"},
                    ExpressionAttributeValues={
                        ":status": "FAILED",
                        ":failureReason": str(exc)[:1024],
                        ":failedAt": int(time.time()),
                    },
                )


if __name__ == "__main__":
    main()
