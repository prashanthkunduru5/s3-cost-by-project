"""Count S3 requests per project from CloudTrail data events."""
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F

EVENTS = """Records array<struct<
    eventSource: string, eventName: string,
    userIdentity: struct<arn: string,
        sessionContext: struct<sessionIssuer: struct<arn: string>>>,
    requestParameters: struct<bucketName: string>>>"""


def requests_by_project(events: DataFrame, owners: DataFrame) -> DataFrame:
    """Group by the role behind each session, then map the role to a project.

    userIdentity.arn changes with every temporary session. The session
    issuer is the role itself, so it stays the same.
    """
    calls = (
        events.select(F.explode("Records").alias("e"))
        .where("e.eventSource = 's3.amazonaws.com'")
        .select(
            F.coalesce(
                "e.userIdentity.sessionContext.sessionIssuer.arn", "e.userIdentity.arn"
            ).alias("role_arn"),
            F.col("e.eventName").alias("operation"),
        )
    )
    return (
        calls.join(F.broadcast(owners), "role_arn", "left")
        .withColumn("project", F.coalesce("project", F.lit("UNMAPPED")))
        .groupBy("project", "operation")
        .agg(F.count("*").alias("requests"))
        .orderBy("project", "operation")
    )


if __name__ == "__main__":
    events_path, owners_path = sys.argv[1:3]
    spark = SparkSession.builder.appName("s3-cost-by-project").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    events = spark.read.schema(EVENTS).option("multiLine", True).json(events_path)
    owners = spark.read.csv(owners_path, header=True)
    requests_by_project(events, owners).show(truncate=False)
