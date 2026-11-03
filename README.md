# Monitoring for Self-Managed Apache Kafka on AWS

> **Important:** This is sample code, for non-production usage. You should work with your security and legal teams to meet your organizational security, regulatory and compliance requirements before deployment. Deploying this sample creates AWS resources that incur charges.

This sample accompanies the AWS Prescriptive Guidance pattern *Monitoring Self-Managed Apache Kafka on AWS Using Amazon EventBridge Scheduler and Amazon CloudWatch*.

## Overview

If you run Apache Kafka or Confluent Platform on Amazon EC2, the metrics you need most during an incident, such as consumer lag and under-replicated partitions, are not in Amazon CloudWatch. This sample adds them without installing anything on the brokers. An AWS Lambda function, invoked every minute by Amazon EventBridge Scheduler, connects to the cluster over TLS through the Kafka Admin and Consumer APIs and publishes the metrics to CloudWatch. CloudWatch alarms watch the metrics and the collector itself, and notify an Amazon Simple Notification Service (Amazon SNS) topic.

![Architecture](docs/architecture.png)

## Layout

```
.
├── src/collector.py          Lambda function: collects the metrics and publishes them to CloudWatch
├── scripts/build_layer.sh    Builds the confluent-kafka Lambda layer from the published wheel
├── scripts/requirements-layer.txt  confluent-kafka version and wheel hashes for the layer
├── template.yaml             AWS CloudFormation template for one cluster
├── tests/tls/                Transport security tests against a local Kafka broker
└── docs/architecture.png     Architecture diagram
```

The function publishes these metrics in the `Kafka` namespace:

| Metric | Dimensions | Meaning |
| --- | --- | --- |
| `ConsumerLag` | Cluster, ConsumerGroup, Topic | Sum over partitions of (high watermark - committed offset) |
| `UnderReplicatedPartitions` | Cluster, Topic; and Cluster | Partitions whose in-sync replica set is smaller than the replica set |
| `BrokerCount` | Cluster | Brokers returned by `describe_cluster()` |

The sample does not collect failed produce requests, which are a broker-side JMX counter that the Admin API can't read, or cluster link status, which is a Confluent Platform feature.

Each consumer group and topic pair is a separate `ConsumerLag` metric, and CloudWatch charges per custom metric. A cluster with many groups and topics creates many metrics; see [Amazon CloudWatch pricing](https://aws.amazon.com/cloudwatch/pricing/). To limit them, filter the groups in `consumer_lag()` in `src/collector.py`.

## Prerequisites

* An AWS account, and the AWS CLI version 2 with credentials that can deploy CloudFormation stacks that create IAM resources.
* Python 3 with pip, and `zip`, to build the Lambda layer.
* Kafka brokers with a `SASL_SSL` or `SSL` listener that the Lambda subnets can reach. The sample uses confluent-kafka 2.16.0 on the Lambda Python 3.12 runtime.
* Private subnets with a path to AWS Secrets Manager and CloudWatch, either through interface endpoints (`com.amazonaws.<region>.secretsmanager` and `com.amazonaws.<region>.monitoring`) or a NAT gateway.
* A security group for the function with outbound access to the broker TLS listener port. On the brokers' security group, allow the TLS listener port from the function's security group only.
* An Amazon S3 bucket for the packaged template and artifacts.

## Deploy

1. **Create a read-only Kafka principal for the collector.** Use a dedicated SCRAM user or client certificate. Don't reuse a superuser or an application's principal. The collector needs only `Describe` on topics and consumer groups:

   ```
   kafka-acls.sh --bootstrap-server <broker>:<port> --command-config <admin.properties> \
     --add --allow-principal User:<collector-user> --operation Describe --topic '*' --group '*'
   ```

   For mutual TLS, the principal is the certificate subject, for example `User:CN=<collector-cn>`, unless the brokers set `ssl.principal.mapping.rules`. Kafka doesn't report missing permissions to the collector: topics and groups it can't describe are left out of the metrics, and `UnderReplicatedPartitions` for the cluster counts only the topics it can see. Grant the ACLs on all topics and groups (`'*'`) unless you want to monitor only some of them.

   If you rotate the credentials, run the rotation with a separate administrative principal that can change SCRAM users or issue certificates. Don't give that permission to the collector's principal.

2. **Store the Kafka credentials.** Create a Secrets Manager secret in one of these JSON formats. Set `ca_pem` when the brokers use a private certificate authority (CA); without it, the broker certificate is verified against the system CA store.

   ```
   SASL_SSL:  {"username": "<user>", "password": "<password>", "ca_pem": "<optional CA bundle>"}
   SSL:       {"certificate_pem": "<client certificate>", "private_key_pem": "<client key>", "ca_pem": "<optional CA bundle>"}
   ```

   Write the JSON to a file rather than the command line, to keep it out of your shell history:

   ```
   aws secretsmanager create-secret --name kafka/<cluster-name>/credentials --secret-string file://secret.json
   rm secret.json
   ```

   If you encrypt the secret with a customer managed key (`--kms-key-id`), pass the key ARN as `SecretKmsKeyArn` when you deploy. The template then allows the function `kms:Decrypt` on that key, only through Secrets Manager (`kms:ViaService`). The key policy must allow the account to use IAM policies for the key, which is the default key policy.

3. **Build the layer.**

   ```
   git clone https://github.com/aws-samples/sample-monitoring-for-apache-kafka-on-aws.git
   cd sample-monitoring-for-apache-kafka-on-aws
   bash scripts/build_layer.sh x86_64
   ```

   The script installs the confluent-kafka wheel only if its SHA-256 hash matches one in `scripts/requirements-layer.txt`.

4. **Deploy one stack per cluster.**

   ```
   aws cloudformation package --template-file template.yaml \
     --s3-bucket <artifact-bucket> --output-template-file packaged.yaml

   aws cloudformation deploy --template-file packaged.yaml --stack-name kafka-metrics-<cluster-name> \
     --capabilities CAPABILITY_IAM \
     --parameter-overrides \
       ClusterName=<cluster-name> \
       BootstrapServers=<broker1>:<tls-port>,<broker2>:<tls-port>,<broker3>:<tls-port> \
       SecurityProtocol=SASL_SSL \
       KafkaSecretArn=<secret-arn> \
       SubnetIds=<subnet-id-1>,<subnet-id-2> \
       SecurityGroupId=<security-group-id> \
       AlertEmail=<optional-email>
   ```

   To alarm on a consumer group, add `ConsumerLagGroup=<group> ConsumerLagTopic=<topic> ConsumerLagThreshold=<messages>`. If you set `AlertEmail`, confirm the subscription in the email from Amazon SNS.

5. **Verify.** The function's log group `/aws/lambda/<function-name>` shows one line per run, for example `{"cluster": "<cluster-name>", "metrics": 6, "seconds": 1.8}`, and the metrics appear in the CloudWatch console under the `Kafka` namespace.

   Right after the first deployment, the alarms that treat missing data as breaching go to `ALARM` and send a notification, because no data has been published yet. They return to `OK` within a few minutes, once the collector has run.

## Parameters

| Parameter | Description |
| --- | --- |
| `ClusterName` | Value of the `Cluster` dimension on every metric |
| `BootstrapServers` | Comma-separated `host:port` list of the brokers' TLS listener |
| `SecurityProtocol` | `SASL_SSL` (SASL/SCRAM over TLS, default) or `SSL` (mutual TLS) |
| `SaslMechanism` | `SCRAM-SHA-512` (default) or `SCRAM-SHA-256` |
| `KafkaSecretArn` | ARN of the Secrets Manager secret with the Kafka credentials |
| `SubnetIds`, `SecurityGroupId` | Private subnets and security group for the function |
| `SecretKmsKeyArn` | Customer managed AWS KMS key that encrypts the Kafka secret, if any |
| `EnvironmentKmsKeyArn` | Optional customer managed AWS KMS key for the function's environment variables |
| `ConsumerLagGroup`, `ConsumerLagTopic`, `ConsumerLagThreshold` | Optional consumer lag alarm for one group and topic |
| `AlertEmail` | Optional email address to subscribe to the alert topic |

## Alarms

| Alarm | Condition | Missing data |
| --- | --- | --- |
| Under-replicated partitions | Maximum > 0 for 3 minutes | Breaching |
| Consumer lag (optional) | Maximum > `ConsumerLagThreshold` for 5 minutes | Breaching |
| Lag and replication (composite) | Both of the above | - |
| Collector errors | Lambda `Errors` > 0 for 3 minutes | Not breaching |
| Collector not running | `FILL(Invocations, 0)` < 1 for 3 minutes | Breaching |
| Scheduler DLQ | Messages in the dead-letter queue | Not breaching |

The Kafka alarms treat missing data as breaching, so they also fire when collection stops. CloudWatch waits several periods before it treats data as missing, so the collector errors and collector not running alarms are the faster signal and identify the cause.

## Cleanup

```
aws cloudformation delete-stack --stack-name kafka-metrics-<cluster-name>
aws cloudformation wait stack-delete-complete --stack-name kafka-metrics-<cluster-name>
aws secretsmanager delete-secret --secret-id kafka/<cluster-name>/credentials
```

Deleting the stack removes the function, layer, schedule, queue, topic, alarms, and log group, and schedules the topic's KMS key for deletion. It does not delete the packaged artifacts in your S3 bucket or the metrics already published to CloudWatch, which expire under CloudWatch retention.

## Tests

`tests/tls/run.sh` runs `src/collector.py` in the AWS Lambda Python 3.12 container image against a local Kafka broker with a `SASL_SSL` listener and an `SSL` listener that requires client certificates. It uses a throwaway private CA and stubs Secrets Manager and CloudWatch, so it makes no AWS calls. It requires Docker.

```
bash tests/tls/run.sh
```

The broker enforces ACLs, and the collector's principals have only `Describe` on topics and groups. The tests check that the collector connects with SASL/SCRAM and with mutual TLS, rejects a broker certificate from an untrusted CA or for a different host name, reports authentication failures with their cause, and refuses a plaintext protocol, and that its principal can't produce or consume.

## Troubleshooting

The function logs one JSON line per run. Kafka connection problems are logged with the librdkafka cause, and the invocation fails with that message:

| Message | Fix |
| --- | --- |
| `SSL handshake failed: ... certificate verify failed` | If the brokers use a private CA, add its certificate to the secret as `ca_pem`. Check that `BootstrapServers` uses the host names in the broker certificates |
| `SASL authentication error: ... invalid credentials` | Check the username and password in the secret, that the SCRAM user exists on the brokers, and that `SaslMechanism` matches the broker |
| `GROUP_AUTHORIZATION_FAILED` | Grant the collector's principal `Describe` on groups (step 1) |
| Topics or consumer groups missing from the metrics | Grant the collector's principal `Describe` on those topics and groups (step 1) |
| `SECURITY_PROTOCOL must be SASL_SSL or SSL` | Point `BootstrapServers` at the brokers' TLS listener |
| `Connect timeout on endpoint URL` for Secrets Manager or CloudWatch | The function's subnets have no route to the service; add the interface endpoint or a NAT gateway |

## Security

See [SECURITY.md](SECURITY.md). The collector connects to Kafka only over TLS and verifies the broker certificate, uses a read-only Kafka principal, and keeps its credentials in Secrets Manager. IAM permissions are limited to the `Kafka` metric namespace and the one secret. Only CloudWatch alarms in this account can publish to the alert topic and use its key, and the template creates no public endpoints.

## Third-party dependencies

This repository contains no third-party code. `scripts/build_layer.sh` downloads the [confluent-kafka](https://pypi.org/project/confluent-kafka/) Python package (Apache License 2.0) from PyPI when you build the layer, pinned by version and hash in `scripts/requirements-layer.txt`. Its binary wheel bundles librdkafka (BSD 2-Clause License), OpenSSL (Apache License 2.0), and zlib (zlib License); the license texts are in the wheel's `LICENSE` file.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SUPPORT.md](SUPPORT.md).

## License

This sample is licensed under the MIT No Attribution (MIT-0) license. See the [LICENSE](LICENSE) file and [NOTICE](NOTICE).
