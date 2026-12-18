#!/usr/bin/env bash
set -euo pipefail
curl --fail -X POST http://localhost:8083/connectors -H 'Content-Type: application/json' --data @ingestion/cdc/postgres-connector.json
