# Changelog

## Unreleased

### Added

* Collector function (`src/collector.py`) that publishes ConsumerLag, UnderReplicatedPartitions, and BrokerCount to CloudWatch, connecting only over SASL_SSL or SSL.
* Layer build script (`scripts/build_layer.sh`) that uses the published confluent-kafka manylinux wheel.
* CloudFormation template (`template.yaml`) with the function, layer, EventBridge Scheduler schedule, dead-letter queue, KMS-encrypted SNS topic, Kafka alarms that treat missing data as breaching, and collector health alarms.
* Transport security tests (`tests/tls/run.sh`) that run the collector in the Lambda Python 3.12 image against a local Kafka broker that enforces ACLs, with a read-only collector principal.
* Layer dependency pinned by version and wheel hash (`scripts/requirements-layer.txt`).
* Optional `SecretKmsKeyArn` parameter for a secret encrypted with a customer managed key.
