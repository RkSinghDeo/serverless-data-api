from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_apigateway as apigw,
    aws_dynamodb as ddb,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_lambda_event_sources as event_sources,
    aws_sqs as sqs,
)
from constructs import Construct

# Both Lambdas are built from the repo root so the api and workers packages
# import the same way they do locally. Without these excludes the asset also
# picks up cdk.out, which synth then copies into itself until the path is too
# long, plus .git, tests and the CDK code, none of which the functions need.
LAMBDA_ASSET_EXCLUDE = [
    "cdk.out",
    ".git",
    ".github",
    ".venv",
    "venv",
    "tests",
    "infrastructure",
    "app.py",
    "cdk.json",
    "*.md",
    "*.ini",
    "requirements*.txt",
    "**/__pycache__",
    "**/.pytest_cache",
]


class ApiStack(Stack):
    """
    Serverless Data API stack.

    FastAPI on Lambda (Mangum) + API Gateway + DynamoDB + SQS FIFO queue.
    Zero servers, zero ops, scales to zero when idle.
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs: object) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── DynamoDB jobs table ───────────────────────────────────────────────
        jobs_table = ddb.Table(
            self, "JobsTable",
            table_name="etl-jobs",
            partition_key=ddb.Attribute(name="job_id", type=ddb.AttributeType.STRING),
            billing_mode=ddb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.RETAIN,
            point_in_time_recovery=True,
        )

        # ── SQS FIFO queue (job queue) ────────────────────────────────────────
        job_queue = sqs.Queue(
            self, "JobQueue",
            queue_name="etl-jobs.fifo",
            fifo=True,
            content_based_deduplication=True,
            visibility_timeout=Duration.minutes(15),
            retention_period=Duration.days(7),
        )

        # ── Shared Lambda role ────────────────────────────────────────────────
        lambda_role = iam.Role(
            self, "LambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ],
        )
        jobs_table.grant_read_write_data(lambda_role)
        job_queue.grant_send_messages(lambda_role)
        job_queue.grant_consume_messages(lambda_role)
        lambda_role.add_to_policy(
            iam.PolicyStatement(actions=["s3:*"], resources=["*"])
        )

        common_env = {
            "JOBS_TABLE": jobs_table.table_name,
            "JOB_QUEUE_URL": job_queue.queue_url,
        }

        # ── API Lambda (FastAPI + Mangum) ─────────────────────────────────────
        api_fn = lambda_.Function(
            self, "ApiFn",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="api.main.handler",
            code=lambda_.Code.from_asset(".", exclude=LAMBDA_ASSET_EXCLUDE),
            role=lambda_role,
            timeout=Duration.seconds(30),
            memory_size=512,
            environment=common_env,
        )

        # ── Worker Lambda (SQS consumer) ──────────────────────────────────────
        worker_fn = lambda_.Function(
            self, "WorkerFn",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="workers.job_processor.handler.handler",
            code=lambda_.Code.from_asset(".", exclude=LAMBDA_ASSET_EXCLUDE),
            role=lambda_role,
            timeout=Duration.minutes(15),
            memory_size=1024,
            environment=common_env,
        )
        worker_fn.add_event_source(
            event_sources.SqsEventSource(
                job_queue,
                batch_size=10,
                report_batch_item_failures=True,
            )
        )

        # ── API Gateway ───────────────────────────────────────────────────────
        api = apigw.RestApi(
            self, "DataApi",
            rest_api_name="serverless-data-api",
            description="Async ETL job submission and result retrieval",
            deploy_options=apigw.StageOptions(
                stage_name="v1",
                throttling_rate_limit=100,
                throttling_burst_limit=200,
            ),
        )

        proxy = api.root.add_resource("{proxy+}")
        proxy.add_method(
            "ANY",
            apigw.LambdaIntegration(api_fn, proxy=True),
        )
        api.root.add_method("ANY", apigw.LambdaIntegration(api_fn, proxy=True))
