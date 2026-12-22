#!/usr/bin/env bash
# Stop/start the Docker containers backing Kind without removing their storage.
set -euo pipefail

ACTION="${1:?Usage: cluster-lifecycle.sh stop|resume [CLUSTER]}"
CLUSTER_NAME="${2:-tracehouse-dev}"
case "$ACTION" in
    stop|resume) ;;
    *) echo "Unknown action: $ACTION (expected stop or resume)" >&2; exit 1 ;;
esac

# Include stopped nodes; Kubernetes and its API are unavailable while stopped.
echo "Discovering Kind nodes for '$CLUSTER_NAME'..."
NODE_IDS=$(docker ps -a --filter "label=io.x-k8s.kind.cluster=${CLUSTER_NAME}" --format '{{.Names}}')
NODES=()
while IFS= read -r node; do
    [[ -z "$node" ]] || NODES+=("$node")
done <<< "$NODE_IDS"

if [[ ${#NODES[@]} -eq 0 ]]; then
    if [[ "$ACTION" == stop ]]; then
        echo "Kind cluster '$CLUSTER_NAME' does not exist; nothing to stop."
        exit 0
    fi
    echo "Kind cluster '$CLUSTER_NAME' does not exist. Run the intended k8s-start command first." >&2
    exit 1
fi

if [[ "$ACTION" == stop ]]; then
    STOP_TIMEOUT="${K8S_STOP_TIMEOUT:-10}"
    if [[ ! "$STOP_TIMEOUT" =~ ^[0-9]+$ ]]; then
        echo "K8S_STOP_TIMEOUT must be a non-negative integer (seconds)." >&2
        exit 1
    fi
    echo "Stopping ${#NODES[@]} nodes in parallel (shutdown timeout: ${STOP_TIMEOUT}s per node)."
    echo "Nodes exceeding the timeout will be forcibly terminated; local storage is retained."
    PIDS=()
    for node in "${NODES[@]}"; do
        (
            echo "Stopping $node..."
            if docker stop --timeout "$STOP_TIMEOUT" "$node" >/dev/null; then
                echo "Stopped $node."
            else
                echo "Failed to stop $node." >&2
                exit 1
            fi
        ) &
        PIDS+=("$!")
    done
    FAILED=false
    for pid in "${PIDS[@]}"; do
        if ! wait "$pid"; then FAILED=true; fi
    done
    if [[ "$FAILED" == true ]]; then
        echo "Some nodes failed to stop. Check Docker status and retry just k8s-stop." >&2
        exit 1
    fi
    echo "Kind cluster '$CLUSTER_NAME' stopped; local data retained. Run just k8s-resume to resume."
else
    docker start "${NODES[@]}"
    # The API may initially refuse connections, before kubectl wait can run.
    API_READY=false
    for ((attempt=0; attempt<60; attempt++)); do
        if kubectl --context "kind-${CLUSTER_NAME}" get --raw=/readyz --request-timeout=5s >/dev/null 2>&1; then
            API_READY=true
            break
        fi
        sleep 2
    done
    if [[ "$API_READY" != true ]]; then
        echo "Cluster containers started, but the Kubernetes API did not become ready." >&2
        exit 1
    fi
    kubectl --context "kind-${CLUSTER_NAME}" wait --for=condition=Ready nodes --all --timeout=180s
    echo "Kind cluster '$CLUSTER_NAME' resumed. Workloads may still be recovering; check just k8s-status."
fi
