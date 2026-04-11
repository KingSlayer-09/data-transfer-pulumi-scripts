# Data Transfer Hub on AWS with Pulumi Python

This repository contains a production-oriented Pulumi Python implementation of the S3-to-S3 data transfer architecture shown below. The stack provisions the full control plane, seeds sample data into the source bucket, and deploys a worker fleet that copies objects into the destination bucket.

![Data Transfer Hub Architecture](dth.gif)

## What the stack deploys

- `Amazon EventBridge` schedule to trigger discovery runs on a fixed cadence
- `AWS Lambda` scheduler that scans the source bucket, deduplicates objects using DynamoDB, and pushes transfer jobs into SQS
- `Amazon SQS` main queue and DLQ for durable transfer work distribution
- `Amazon EC2 Auto Scaling Group` of workers that poll SQS and copy objects from source to destination
- `AWS Step Functions` state machine that scales the worker fleet up or down based on queued backlog
- `Amazon DynamoDB` table to track object status such as `QUEUED`, `TRANSFERRED`, and `FAILED`
- `AWS Secrets Manager` secret for worker configuration or external credential references
- `Amazon SNS` email notification path for failures
- `Amazon CloudWatch` alarm on the DLQ
- `Amazon S3` source and destination buckets with versioning, encryption, public access blocking, and lifecycle controls
- Seed objects uploaded into the source bucket during deployment from [`infra/sample-data`](infra/sample-data)

## Implemented flow

1. EventBridge invokes the scheduler Lambda based on `schedulerExpression`.
2. The Lambda scans the source bucket under `landing/`.
3. Each new or changed object is recorded in DynamoDB and sent to the transfer SQS queue.
4. The Lambda starts a Step Functions execution with the calculated desired worker capacity.
5. Step Functions updates the EC2 Auto Scaling Group desired capacity.
6. EC2 workers poll SQS, copy objects from the source bucket to the destination bucket, and update DynamoDB.
7. Messages that repeatedly fail are moved to the DLQ.
8. A CloudWatch alarm on the DLQ publishes to SNS, which sends a failure email notification.
9. New source bucket object-create events are also sent to EventBridge, so newly uploaded files can be discovered without waiting for the next scheduled run.

## Repository layout

```text
.
|-- dth.drawio
|-- dth.gif
|-- README.md
`-- infra
    |-- __main__.py
    |-- Pulumi.dev.yaml
    |-- Pulumi.prod.yaml
    |-- Pulumi.yaml
    |-- lambda_src
    |   `-- scheduler.py
    |-- runtime
    |   `-- worker.py
    |-- sample-data
    |   |-- customers
    |   |   `-- customer-001.json
    |   |-- orders
    |   |   `-- order-1001.json
    |   `-- reports
    |       `-- daily-summary.csv
    `-- requirements.txt
```

## Pulumi stack files

- [`infra/__main__.py`](infra/__main__.py) provisions the entire AWS architecture.
- [`infra/lambda_src/scheduler.py`](infra/lambda_src/scheduler.py) is the Lambda runtime that inventories source data and enqueues work.
- [`infra/runtime/worker.py`](infra/runtime/worker.py) is installed on EC2 instances through user data and performs the object copy.

## Configuration

The existing stack files already include sensible defaults for `dev` and `prod`.

### Required values

- `amiId`: Hardened AMI used by the EC2 worker launch template
- `alertEmail`: Email address subscribed to SNS notifications

### Optional values

- `workerInstanceType`: Defaults to `t3.medium`
- `workerMaxSize`: Defaults to `4`
- `schedulerExpression`: Defaults to `rate(1 hour)`
- `createSecret`: When `true`, Pulumi creates a placeholder Secrets Manager secret
- `secretArn`: Required when `createSecret` is `false`

## Deployment

### 1. Install dependencies

```powershell
cd infra
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Select or initialize a stack

```powershell
pulumi stack init dev
pulumi stack select dev
```

If the stack already exists, only run `pulumi stack select`.

### 3. Set stack configuration

```powershell
pulumi config set aws:region ap-south-1
pulumi config set data-transfer-hub:amiId ami-xxxxxxxxxxxxxxxxx
pulumi config set data-transfer-hub:alertEmail you@example.com
pulumi config set data-transfer-hub:workerMaxSize 4
pulumi config set data-transfer-hub:schedulerExpression "rate(15 minutes)"
```

If you want to reuse an existing secret instead of creating a placeholder one:

```powershell
pulumi config set data-transfer-hub:createSecret false
pulumi config set data-transfer-hub:secretArn arn:aws:secretsmanager:ap-south-1:123456789012:secret:dth/creds
```

### 4. Preview and deploy

```powershell
pulumi preview
pulumi up
```

## Seed data behavior

During `pulumi up`, the files inside [`infra/sample-data`](infra/sample-data) are uploaded to the source bucket under the `landing/` prefix:

- `landing/customers/customer-001.json`
- `landing/orders/order-1001.json`
- `landing/reports/daily-summary.csv`

After the scheduler runs, workers copy these objects to the destination bucket using the prefix stored in Secrets Manager. The default destination prefix is `replicated/`.

## Production considerations

- Replace the sample `amiId` with a hardened image that already contains your approved OS baseline.
- The current implementation uses the default VPC and its subnets for faster adoption. For stricter production controls, move the worker ASG into dedicated private subnets and add VPC endpoints or egress controls.
- Confirm the SNS email subscription after the first deployment, otherwise alarm notifications will not be delivered.
- Replace the placeholder secret contents with real transfer settings if workers need external credentials or custom prefixes.
- Add CI validation such as `pulumi preview`, policy packs, and security scanning before promoting to production.

## Outputs

The Pulumi stack exports:

- source bucket name
- destination bucket name
- SQS queue and DLQ URLs
- DynamoDB table name
- SNS topic ARN
- Step Functions ARN
- Lambda function name
- Auto Scaling Group name
- number of seed objects uploaded

## Verification

I validated the Python source locally with:

```powershell
python -m compileall infra
```

That confirms the Pulumi program, Lambda handler, and worker runtime are syntactically valid. A full `pulumi preview` or `pulumi up` still needs AWS credentials and the target AMI available in your account.
