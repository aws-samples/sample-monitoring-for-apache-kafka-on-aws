# Security

## Reporting security issues

If you discover a potential security issue in this sample, notify AWS Security through the [vulnerability reporting page](https://aws.amazon.com/security/vulnerability-reporting/) or by email to aws-security@amazon.com. Please do not create a public GitHub issue.

## Security notes for this sample

This is sample code for experimentation and learning, not for production use as-is. Review it against your own security requirements before you use it.

* **Encrypted connections only.** The collector connects to Kafka only with `SASL_SSL` (SASL/SCRAM over TLS) or `SSL` (mutual TLS), and stops at start-up for any other protocol. It always verifies the broker certificate and host name.
* **Read-only Kafka principal.** Give the collector a dedicated SCRAM user or client certificate with only `Describe` on topics and consumer groups (README, Deploy step 1). Keep the principal that rotates credentials separate.
* **Credentials.** Kafka credentials are read from AWS Secrets Manager on every invocation and never stored in environment variables or logs. TLS material from the secret is written to `/tmp` with owner-only permissions. If the secret uses a customer managed KMS key, set `SecretKmsKeyArn`; the function can then decrypt with that key only through Secrets Manager.
* **Least privilege.** The function role can call `cloudwatch:PutMetricData` only for the `Kafka` namespace and `secretsmanager:GetSecretValue` only for the configured secret, plus the VPC network interface permissions Lambda needs. The EventBridge Scheduler role can invoke only this function and send only to its dead-letter queue.
* **No public endpoints.** The template creates no API, load balancer, or public network path. The function runs in the private subnets you choose. Allow the brokers' TLS port from the function's security group only.
* **Encryption at rest.** The SNS topic is encrypted with a customer managed AWS KMS key whose policy lets only CloudWatch alarms in this account and Region use it (`aws:SourceAccount` and `aws:SourceArn`), and the SQS dead-letter queue uses SQS managed server-side encryption. Lambda encrypts environment variables with an AWS managed key, or with your customer managed key if you set `EnvironmentKmsKeyArn`.
* **Supply chain.** The layer build installs confluent-kafka only when the wheel's SHA-256 hash matches `scripts/requirements-layer.txt`.
* **Cleanup.** See "Cleanup" in README.md.
