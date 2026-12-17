#!/usr/bin/env bash
set -euo pipefail
docker compose --profile processing up -d stream-bronze
docker compose logs -f stream-bronze
