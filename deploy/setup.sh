#!/bin/bash
# One-time host setup for the DOCKER COMPOSE deployment of policy-data-infrastructure.
# (Production runs the native binary under systemd; see deploy/pdi.service and
# deploy/OPERATIONS.md. This script is for the Compose setup only.)
# Usage: ssh user@host 'bash -s' < deploy/setup.sh
set -euo pipefail

# Install Docker if not present
if ! command -v docker &> /dev/null; then
    curl -fsSL https://get.docker.com | sh
fi

# Create app directory
mkdir -p /opt/pdi
cd /opt/pdi

# Create .env template
# No default password: docker-compose.yml refuses to start without one.
cat > .env.example <<'ENV'
# Choose a long random value, for example: openssl rand -base64 24
PDI_DB_PASSWORD=
PDI_PORT=8340
# The database port is published on 127.0.0.1 only.
PDI_DB_PORT=5432
CENSUS_API_KEY=
ENV

echo "Setup complete. Copy .env.example to .env, set PDI_DB_PASSWORD and CENSUS_API_KEY, then run: docker compose up -d"
