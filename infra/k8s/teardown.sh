#!/bin/bash
# ClickHouse Kubernetes Teardown Script
# Removes the Kind cluster and all resources

set -e

CLUSTER_NAME="tracehouse-dev"

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }

# Kind deletion is idempotent and also discovers stopped node containers.
# Let Docker/Kind failures propagate instead of treating them as an absent cluster.
log_info "Deleting Kind cluster '${CLUSTER_NAME}' and its local data..."
kind delete cluster --name "${CLUSTER_NAME}"
log_info "Cluster deleted successfully"
