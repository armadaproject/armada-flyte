#!/usr/bin/env bash
# Bring up the whole devbox in one shot: a kind cluster with Armada (operator + deps + CRs), Traefik,
# the Flyte 2 backend, and the connector, plus the queue and the venv, ready to run the examples.
#
#   ./hack/up.sh
#   ./.venv/bin/python examples/hello.py
#
# Tear down with ./hack/down.sh (a bare `kind delete cluster` leaves the stale Flyte upload cache
# that down.sh clears, which would 404 the first submit on the next devbox).
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
HACK="$ROOT/hack"
CLUSTER="${KIND_CLUSTER:-armada}"

echo "==> preflight: required tools and a running Docker"
missing=""
for t in docker kind helm kubectl python3; do
  command -v "$t" >/dev/null 2>&1 || missing="$missing $t"
done
[ -n "$missing" ] && { echo "    missing required tool(s):$missing" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "    Docker is not running; start it and retry" >&2; exit 1; }

echo "==> kind cluster '$CLUSTER'"
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo "    cluster exists (reusing; 'kind delete cluster --name $CLUSTER' to recreate)"
  # A cluster not created from hack/kind-config.yaml lacks the host port mappings, and the devbox
  # would only fail minutes later with a misleading error. Probe :30080 (the Flyte API): it is the
  # mapping other Armada setups (e.g. the armada-operator quickstart, which maps 30000-30002) lack.
  if ! docker port "${CLUSTER}-control-plane" 2>/dev/null | grep -q ":30080"; then
    echo "    cluster '$CLUSTER' is missing the kind-config.yaml port mappings (no host :30080)." >&2
    echo "    Recreate it: kind delete cluster --name $CLUSTER && ./hack/up.sh" >&2
    exit 1
  fi
else
  kind create cluster --name "$CLUSTER" --config "$HACK/kind-config.yaml"
fi

# flyte-binary watches its --config file and exits 1 -- silently, on some builds -- when no inotify
# instance is available. The limit is per-UID, and kubelet plus one containerd-shim per pod already
# hold most of the common default of 128, so whether Flyte still fits is a race.
#
# The knob is not namespaced: a write inside a node container applies to the whole kernel, which is a
# disposable VM under Docker/Rancher Desktop but the developer's own machine on native Linux. So
# report it by default, and only apply it when asked.
INOTIFY_MIN="${INOTIFY_MIN:-512}"
inotify_have=$(docker run --rm alpine sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 0)
if [ "${inotify_have:-0}" -lt "$INOTIFY_MIN" ]; then
  if [ "${ALLOW_HOST_SYSCTL:-0}" = "1" ]; then
    echo "==> raising the kernel's inotify limits (ALLOW_HOST_SYSCTL=1)"
    for node in $(kind get nodes --name "$CLUSTER"); do
      docker exec "$node" sysctl -q -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576
    done
    echo "    fs.inotify.max_user_instances=1024 (runtime only; resets when the kernel restarts)"
  else
    echo "    NOTE: fs.inotify.max_user_instances is $inotify_have; flyte-binary may fail to start." >&2
    echo "    This limit is shared kernel-wide and cannot be set per container. To raise it:" >&2
    echo "      sudo sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576" >&2
    echo "    Or re-run with ALLOW_HOST_SYSCTL=1 to let this script apply it (Docker/Rancher Desktop" >&2
    echo "    users are only changing their Docker VM; on native Linux this is your own kernel)." >&2
    echo "    Either way it is runtime-only and resets when the kernel restarts, so it may be needed" >&2
    echo "    again after a reboot." >&2
  fi
fi

echo "==> Armada"
KIND_CLUSTER="$CLUSTER" "$HACK/setup-armada.sh"

echo "==> Python venv (for the examples)"
# pip enforces the supported range (pyproject requires-python >=3.10) if python3 is too old.
[ -d .venv ] || python3 -m venv .venv
./.venv/bin/pip install -q -e .

echo "==> Flyte + connector"
KIND_CLUSTER="$CLUSTER" ./demo/setup.sh

echo
echo "Devbox up. Run an example:"
echo "  ./.venv/bin/python examples/hello.py"
echo "  ./.venv/bin/python examples/dag.py"
