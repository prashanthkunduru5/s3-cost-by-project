# S3 requests by project

An AWS bill shows what S3 requests cost, but not which project made them. This PySpark job works that out from CloudTrail data events.

The caller's `userIdentity.arn` changes with every temporary session. The role behind it, `sessionContext.sessionIssuer.arn`, stays the same. So the job groups by the role, then maps each role to a project. A role with no owner shows up as `UNMAPPED` instead of being dropped.

## Run it

Needs Java 17 or later.

```bash
pip install pyspark pytest
python attribute.py events.json owners.csv
pytest
```

This is a small demo with made-up events. The output is request counts. Multiply them by your region's S3 prices to get a cost.
