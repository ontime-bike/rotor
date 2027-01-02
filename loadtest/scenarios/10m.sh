#!/usr/bin/env bash
# Adds the tasks of the 10 million task scenario: hourly queues of 8M and 20K tasks, and ten queues of 200K
# tasks that run every 5 minutes. The consumers in docker-compose.10m.yml set the frequencies.
#
#   SCALE=0.01 loadtest/scenarios/10m.sh
#
# Set CLUSTER=1 for the three nodes of docker-compose.cluster.yml and docker-compose.cluster.10m.yml.
#
# Runs the CLI in Docker, on the network of the Compose project. Set ROTOR_CLI to run it another way.
set -euo pipefail

SCALE=${SCALE:-1}
if [ "${CLUSTER:-0}" = 1 ]; then
    server=http://envoy:8080
    network=rotor-loadtest-cluster-10m_default
    token=${ROTOR_CLIENT_TOKEN:-loadtest-client-token}
else
    server=http://rotor:8080
    network=rotor-loadtest-10m_default
    token=${ROTOR_CLIENT_TOKEN:-}
fi
export ROTOR_TOKEN=${ROTOR_TOKEN:-$token}

if [ -z "${ROTOR_CLI:-}" ]; then
    export ROTOR_ADDRESS=${ROTOR_ADDRESS:-$server}
    docker build -q -t rotor-cli -f "$(dirname "$0")/../Dockerfile.cli" "$(dirname "$0")/../.." >/dev/null
    ROTOR_CLI="docker run --rm --network ${ROTOR_NETWORK:-$network} -e ROTOR_ADDRESS -e ROTOR_TOKEN rotor-cli"
fi

# seed <queue> <tasks at full scale> <period over which the first runs are spread>
seed() {
    local tasks
    tasks=$(awk -v n="$2" -v s="$SCALE" 'BEGIN { t = int(n * s + 0.5); print (t < 1 ? 1 : t) }')
    $ROTOR_CLI seed --create-queue --queue "$1" --tasks "$tasks" --spread "$3" \
        --payload-bytes "${PAYLOAD_BYTES:-256}" --json-payload --concurrency "${SEED_CONCURRENCY:-8}"
}

seed hourly-8m 8000000 1h
seed hourly-20k 20000 1h
for i in $(seq -w 1 10); do
    seed "every-5m-$i" 200000 5m
done
