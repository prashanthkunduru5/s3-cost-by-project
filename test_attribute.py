from pyspark.sql import SparkSession

from attribute import EVENTS, requests_by_project


def test_sessions_of_one_role_are_counted_together():
    spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2).getOrCreate()
    events = spark.read.schema(EVENTS).option("multiLine", True).json("events.json")
    owners = spark.read.csv("owners.csv", header=True)
    rows = {(r.project, r.operation): r.requests for r in requests_by_project(events, owners).collect()}
    assert rows == {
        ("outage", "GetObject"): 2,
        ("outage", "PutObject"): 1,
        ("billing", "ListObjects"): 1,
        ("UNMAPPED", "GetObject"): 1,
    }
