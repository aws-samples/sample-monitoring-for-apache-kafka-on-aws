#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# Transport-security tests for src/collector.py, run in the AWS Lambda Python 3.12 container image
# against a local Kafka broker with SASL_SSL and SSL listeners and a throwaway private CA.
# No AWS calls: Secrets Manager and CloudWatch are stubbed in harness.py. Requires Docker.
#   tests/tls/run.sh
set -euo pipefail
cd "$(dirname "$0")"
SRC=../../src
NET=apg-kafka-tls
KIMG=apache/kafka:4.1.0
LIMG=public.ecr.aws/lambda/python:3.12

[ -d certs ] || ./gen-certs.sh
LAYER=../../build/test-layer
if [ ! -d $LAYER/python/confluent_kafka ]; then
  mkdir -p $LAYER/python
  python3 -m pip install -q --platform manylinux_2_28_aarch64 --python-version 3.12 --implementation cp \
    --only-binary=:all: --require-hashes --no-deps --target $LAYER/python -r ../../scripts/requirements-layer.txt
fi

docker rm -f apg-kafka >/dev/null 2>&1 || true
docker network create $NET >/dev/null 2>&1 || true
docker run -d --name apg-kafka --hostname kafka --network $NET --network-alias kafka-other-name \
  -v "$PWD/certs:/certs:ro" -v "$PWD/server.properties:/etc/kafka-test/server.properties:ro" \
  --entrypoint sh $KIMG -c '/opt/kafka/bin/kafka-storage.sh format --standalone -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c /etc/kafka-test/server.properties >/dev/null && exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka-test/server.properties' >/dev/null
kafka() { docker exec apg-kafka "/opt/kafka/bin/$1" "${@:2}"; }   # run a Kafka CLI tool in the broker container
for _ in $(seq 1 60); do kafka kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break; sleep 2; done

kafka kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users --entity-name apg-monitor \
  --add-config 'SCRAM-SHA-512=[iterations=8192,password=test-secret]' >/dev/null
# Read-only ACLs for the collector, as in the README: the SCRAM user and the mTLS certificate subject.
for principal in User:apg-monitor User:CN=apg-monitor; do
  kafka kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal "$principal" \
    --operation Describe --topic '*' --group '*' >/dev/null
done
kafka kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --replication-factor 1 >/dev/null
docker exec apg-kafka sh -c 'seq 1 500 | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders' >/dev/null
# Consume 200 messages and commit, leaving 300 as lag.
kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group orders-app \
  --from-beginning --max-messages 200 >/dev/null 2>&1
echo "kafka ready: topic orders (500 messages), group orders-app committed 200 (expected lag 300)"

CA=$(python3 -c 'import json;print(json.dumps(open("certs/ca.pem").read()))')
CERT=$(python3 -c 'import json;print(json.dumps(open("certs/client.pem").read()))')
KEY=$(python3 -c 'import json;print(json.dumps(open("certs/client.key").read()))')

run_case() {   # name protocol bootstrap secret_json
  docker run --rm --network $NET -v "$PWD/$SRC:/var/task:ro" -v "$(cd $LAYER && pwd)/python:/opt/python:ro" \
    -v "$PWD/harness.py:/harness.py:ro" -e PYTHONPATH=/opt/python -e AWS_DEFAULT_REGION=eu-west-2 \
    -e AWS_ACCESS_KEY_ID=stub -e AWS_SECRET_ACCESS_KEY=stub \
    -e BOOTSTRAP_SERVERS="$3" -e SECRET_ARN=stub -e CLUSTER_NAME=local-test -e SECURITY_PROTOCOL="$2" \
    -e SECRET_JSON="$4" --entrypoint python3 $LIMG /harness.py "$1" 2>/dev/null | grep "\"case\"" | tail -1
}
FAILED=0
expect() {   # name expected_result expected_substring output
  if [[ "$4" == *"\"result\": \"$2\""* && "$4" == *"$3"* ]]; then echo "PASS  $1"
  else echo "FAIL  $1: expected $2 containing '$3'"; echo "      got: $4"; FAILED=1; fi
}
# Secrets are built in variables first: inside "$(...)" the JSON braces would otherwise be
# brace-expanded by the shell.
SCRAM_OK="{\"username\":\"apg-monitor\",\"password\":\"test-secret\",\"ca_pem\":$CA}"
SCRAM_BAD="{\"username\":\"apg-monitor\",\"password\":\"wrong\",\"ca_pem\":$CA}"
SCRAM_NO_CA="{\"username\":\"apg-monitor\",\"password\":\"test-secret\"}"
MTLS_OK="{\"certificate_pem\":$CERT,\"private_key_pem\":$KEY,\"ca_pem\":$CA}"
LAG='ConsumerLag{local-test,orders-app,orders}=300'

out=$(run_case sasl_ssl_private_ca SASL_SSL kafka:9094 "$SCRAM_OK");          expect sasl_ssl_private_ca ok "$LAG" "$out"
out=$(run_case mtls_private_ca SSL kafka:9095 "$MTLS_OK");                    expect mtls_private_ca ok "$LAG" "$out"
out=$(run_case sasl_wrong_password SASL_SSL kafka:9094 "$SCRAM_BAD");         expect sasl_wrong_password error 'invalid credentials' "$out"
out=$(run_case sasl_ssl_no_ca SASL_SSL kafka:9094 "$SCRAM_NO_CA");            expect sasl_ssl_no_ca error 'certificate verify failed' "$out"
out=$(run_case sasl_plaintext_refused SASL_PLAINTEXT kafka:9094 "$SCRAM_OK"); expect sasl_plaintext_refused import_error 'must be SASL_SSL or SSL' "$out"
# Same broker reached through a name that is not in its certificate: host name verification must refuse it.
out=$(run_case sasl_ssl_wrong_hostname SASL_SSL kafka-other-name:9094 "$SCRAM_OK"); expect sasl_ssl_wrong_hostname error 'certificate verify failed' "$out"

# The collector's ACLs are read-only: producing to and consuming from a topic must be refused.
denied=$(docker run --rm --network $NET -v "$PWD/certs:/certs:ro" --entrypoint sh $KIMG -c '
  printf "%s\n" "security.protocol=SASL_SSL" "sasl.mechanism=SCRAM-SHA-512" \
    "sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"apg-monitor\" password=\"test-secret\";" \
    "ssl.truststore.type=PKCS12" "ssl.truststore.location=/certs/truststore.p12" "ssl.truststore.password=testpass" > /tmp/client.properties
  echo x | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9094 --producer.config /tmp/client.properties --topic orders 2>&1 | grep -c AuthorizationException
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9094 --consumer.config /tmp/client.properties --topic orders \
    --group orders-app --timeout-ms 10000 2>&1 | grep -c AuthorizationException' | tr '\n' ' ')
if [[ "$denied" =~ ^[1-9][0-9]*\ [1-9][0-9]*\ $ ]]; then echo "PASS  collector_principal_read_only"
else echo "FAIL  collector_principal_read_only: produce and consume were not both refused ($denied)"; FAILED=1; fi

docker rm -f apg-kafka >/dev/null; docker network rm $NET >/dev/null
exit $FAILED
