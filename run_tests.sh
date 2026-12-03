#!/bin/sh

# Exit immediately if a command exits with a non-zero status.
set -e

# Run tests using docker-compose configuration.
# Prefer the Compose v2 plugin ("docker compose"): current GitHub runners (ubuntu-latest, Ubuntu 26.04) install
# docker-compose-v2, which provides no standalone "docker-compose" command. Fall back to the standalone command.
if docker compose version >/dev/null 2>&1; then
    docker compose up --abort-on-container-exit --exit-code-from test
else
    docker-compose up --abort-on-container-exit --exit-code-from test
fi
