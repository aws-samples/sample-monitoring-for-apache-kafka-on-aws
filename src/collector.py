# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
"""Collect Kafka operational metrics through the Admin and Consumer APIs and publish them to
Amazon CloudWatch.

Invoked by Amazon EventBridge Scheduler. Publishes, in the namespace METRIC_NAMESPACE:
  ConsumerLag                 per Cluster, ConsumerGroup, Topic (sum of high watermark - committed offset)
  UnderReplicatedPartitions   per Cluster, Topic and per Cluster (partitions whose ISR < replicas)
  BrokerCount                 per Cluster

Connections are always encrypted: SECURITY_PROTOCOL must be SASL_SSL (SASL/SCRAM over TLS) or
SSL (mutual TLS). Credentials come from the AWS Secrets Manager secret SECRET_ARN on every
invocation, so rotated credentials are picked up without a redeploy. Secret format (JSON):
  SASL_SSL: {"username": "...", "password": "...", "ca_pem": "<optional CA bundle>"}
  SSL:      {"certificate_pem": "...", "private_key_pem": "...", "ca_pem": "<optional CA bundle>"}
Without ca_pem, the broker certificate is verified against the system CA store.
"""
import json
import os
import time

import boto3
from botocore.config import Config
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.environ["BOOTSTRAP_SERVERS"]
SECRET_ARN = os.environ["SECRET_ARN"]
CLUSTER = os.environ["CLUSTER_NAME"]
NAMESPACE = os.environ.get("METRIC_NAMESPACE", "Kafka")
PROTOCOL = os.environ.get("SECURITY_PROTOCOL", "SASL_SSL")
MECHANISM = os.environ.get("SASL_MECHANISM", "SCRAM-SHA-512")
TIMEOUT = 10
# /tmp is the only writable path in Lambda; the directory is 0700 and the files 0600.
TLS_DIR = "/tmp/kafka-tls"  # nosec B108

if PROTOCOL not in ("SASL_SSL", "SSL"):
    raise ValueError(f"SECURITY_PROTOCOL must be SASL_SSL or SSL, not {PROTOCOL}: "
                     "credentials must not cross the network in clear text")

_aws = Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 3, "mode": "standard"})
secrets = boto3.client("secretsmanager", config=_aws)
cloudwatch = boto3.client("cloudwatch", config=_aws)


def _write_pem(name, content):
    """Write a PEM file to /tmp once per execution environment; rewrite only if it changed."""
    os.makedirs(TLS_DIR, mode=0o700, exist_ok=True)
    path = os.path.join(TLS_DIR, name)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as existing:
            if existing.read() == content:
                return path
    with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
        f.write(content)
    return path


_kafka_errors = []


def _log_kafka_error(err):
    """Log librdkafka errors (authentication, TLS, connectivity) so the cause is in CloudWatch Logs."""
    _kafka_errors.append((err.name(), err.str()))
    print(json.dumps({"kafka_error": err.name(), "detail": err.str()}))


def kafka_config():
    """Build the librdkafka configuration from the Secrets Manager secret (TLS always on)."""
    secret = json.loads(secrets.get_secret_value(SecretId=SECRET_ARN)["SecretString"])
    conf = {"bootstrap.servers": BOOTSTRAP, "security.protocol": PROTOCOL,
            "ssl.endpoint.identification.algorithm": "https", "error_cb": _log_kafka_error}
    conf["ssl.ca.location"] = _write_pem("ca.pem", secret["ca_pem"]) if secret.get("ca_pem") else "probe"
    if PROTOCOL == "SASL_SSL":
        conf.update({"sasl.mechanism": MECHANISM, "sasl.username": secret["username"],
                     "sasl.password": secret["password"]})
    else:
        conf.update({"ssl.certificate.location": _write_pem("client.pem", secret["certificate_pem"]),
                     "ssl.key.location": _write_pem("client.key", secret["private_key_pem"])})
    return conf


def metric(name, value, **dimensions):
    """One PutMetricData datum with the Cluster dimension and any extra dimensions."""
    return {"MetricName": name, "Unit": "Count", "Value": value,
            "Dimensions": [{"Name": k, "Value": str(v)} for k, v in {"Cluster": CLUSTER, **dimensions}.items()]}


def consumer_lag(admin, conf):
    """ConsumerLag per group and topic: sum over partitions of high watermark - committed offset."""
    groups = admin.list_consumer_groups(request_timeout=TIMEOUT).result(timeout=TIMEOUT)
    out = []
    consumer = Consumer({**conf, "group.id": "kafka-metrics-collector", "enable.auto.commit": False})
    try:
        for group in (g.group_id for g in groups.valid):
            request = [ConsumerGroupTopicPartitions(group)]
            offsets = admin.list_consumer_group_offsets(request, request_timeout=TIMEOUT)[group].result(timeout=TIMEOUT)
            lag = {}
            for tp in offsets.topic_partitions:
                if tp.offset < 0:                      # no committed offset for this partition
                    continue
                _, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=TIMEOUT)
                lag[tp.topic] = lag.get(tp.topic, 0) + max(high - tp.offset, 0)
            out += [metric("ConsumerLag", v, ConsumerGroup=group, Topic=t) for t, v in lag.items()]
    finally:
        consumer.close()
    return out


def replication(admin):
    """UnderReplicatedPartitions per topic and for the cluster, and BrokerCount."""
    cluster = admin.describe_cluster(request_timeout=TIMEOUT).result(timeout=TIMEOUT)
    topics = [t for t in admin.list_topics(timeout=TIMEOUT).topics if not t.startswith("__")]
    out, total = [], 0
    if topics:
        for name, future in admin.describe_topics(TopicCollection(topics), request_timeout=TIMEOUT).items():
            urp = sum(1 for p in future.result(timeout=TIMEOUT).partitions if len(p.isr) < len(p.replicas))
            total += urp
            out.append(metric("UnderReplicatedPartitions", urp, Topic=name))
    return out + [metric("UnderReplicatedPartitions", total), metric("BrokerCount", len(cluster.nodes))]


def handler(_event, _context):
    """Lambda entry point, invoked by EventBridge Scheduler. The event payload is not used."""
    start = time.monotonic()
    conf = kafka_config()
    admin = AdminClient(conf)
    _kafka_errors.clear()
    try:
        data = consumer_lag(admin, conf) + replication(admin)
    except Exception as exc:  # pylint: disable=broad-exception-caught  # re-raised with the Kafka cause
        admin.poll(1)                                    # deliver queued librdkafka errors to error_cb
        # Prefer the specific error (for example _AUTHENTICATION or _SSL) over the generic _ALL_BROKERS_DOWN.
        specific = [detail for name, detail in _kafka_errors if name != "_ALL_BROKERS_DOWN"]
        cause = (specific or [detail for _, detail in _kafka_errors] or [repr(exc)])[-1]
        raise RuntimeError(f"Kafka collection failed for {CLUSTER}: {cause}") from exc
    for i in range(0, len(data), 1000):                  # PutMetricData accepts up to 1,000 metrics per call
        cloudwatch.put_metric_data(Namespace=NAMESPACE, MetricData=data[i:i + 1000])
    result = {"cluster": CLUSTER, "metrics": len(data), "seconds": round(time.monotonic() - start, 2)}
    print(json.dumps(result))
    return result
