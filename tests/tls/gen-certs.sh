#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# Throwaway CA, broker certificate (SAN kafka) and client certificate for tests/tls/run.sh.
# Valid for 2 days; never use these outside the test.
set -euo pipefail
cd "$(dirname "$0")"; rm -rf certs; mkdir certs; cd certs
P=testpass
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=apg-test-ca" -keyout ca.key -out ca.pem 2>/dev/null
for n in broker client; do
  cn=$([ $n = broker ] && echo kafka || echo apg-monitor)
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$cn" -keyout $n.key -out $n.csr 2>/dev/null
  printf 'subjectAltName=DNS:%s\n' "$cn" > $n.ext
  openssl x509 -req -in $n.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile $n.ext -out $n.pem 2>/dev/null
done
openssl pkcs12 -export -in broker.pem -inkey broker.key -certfile ca.pem -name kafka -passout pass:$P -out broker.p12
keytool -importcert -noprompt -alias ca -file ca.pem -storetype PKCS12 -keystore truststore.p12 -storepass $P >/dev/null 2>&1
chmod 644 ./*          # readable by the broker container; throwaway test material only
echo "certs ready"
