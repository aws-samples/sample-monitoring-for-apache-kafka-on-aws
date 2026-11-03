#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# Build the confluent-kafka Lambda layer from the published manylinux wheel (librdkafka with
# SSL and SASL/SCRAM bundled). The version and wheel hashes are pinned in requirements-layer.txt,
# and pip refuses any file whose hash does not match. Runs on any OS with Python 3 and pip.
#   scripts/build_layer.sh [x86_64|arm64]      -> build/kafka-layer.zip
set -euo pipefail
cd "$(dirname "$0")/.."
ARCH=${1:-x86_64}
case $ARCH in x86_64) PLATFORM=manylinux_2_28_x86_64 ;; arm64) PLATFORM=manylinux_2_28_aarch64 ;;
  *) echo "architecture must be x86_64 or arm64" >&2; exit 1 ;; esac

rm -rf build/layer build/kafka-layer.zip && mkdir -p build/layer/python
python3 -m pip install --quiet --platform "$PLATFORM" --python-version 3.12 --implementation cp \
  --only-binary=:all: --require-hashes --no-deps --target build/layer/python -r scripts/requirements-layer.txt
(cd build/layer && zip -qr9 ../kafka-layer.zip python)
VERSION=$(sed -n 's/^confluent-kafka==\([0-9.]*\).*/\1/p' scripts/requirements-layer.txt)
echo "build/kafka-layer.zip (confluent-kafka $VERSION, Python 3.12, $ARCH)"
