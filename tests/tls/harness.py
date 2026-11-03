# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
"""Run collector.handler once with Secrets Manager and CloudWatch stubbed, and print one JSON
result line. Usage: harness.py <case-name>. The secret JSON comes from the SECRET_JSON variable."""
# pylint: disable=broad-exception-caught,import-outside-toplevel
import json
import os
import sys

CASE = sys.argv[1]
sys.path.insert(0, "/var/task")


def report(result, **fields):
    """Print the single result line that run.sh checks."""
    print(json.dumps({"case": CASE, "result": result, **fields}))


def main():
    """Import the collector (which validates SECURITY_PROTOCOL), run it, and report the outcome."""
    try:
        import collector
    except Exception as exc:
        report("import_error", error=str(exc))
        return
    published = []
    collector.secrets.get_secret_value = lambda SecretId: {"SecretString": os.environ["SECRET_JSON"]}
    collector.cloudwatch.put_metric_data = lambda Namespace, MetricData: published.extend(MetricData)
    try:
        result = collector.handler({}, None)
    except Exception as exc:
        report("error", error=f"{type(exc).__name__}: {exc}"[:300])
        return
    summary = sorted(
        f'{m["MetricName"]}{{{",".join(d["Value"] for d in m["Dimensions"])}}}={m["Value"]:g}' for m in published)
    report("ok", handler=result, metrics=summary)


main()
