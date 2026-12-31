#!/usr/bin/env bash
# Foreground services in transient units of the disposable VM.
set -euo pipefail
umask 077
LAB_ROOT=$HOME
cd "$(dirname "$0")"
test "$PWD" = "$LAB_ROOT/lab"
test "$(id -u)" != 0
unit=(sudo systemd-run --collect --uid="$(id -un)" --property=MemoryAccounting=yes --property=CPUAccounting=yes)
profile=${PROFILE:-oc}
host=$LAB_ROOT/gateway
case "$profile" in
  oc|codex|paired) ;;
  *) exit 2 ;;
esac
case "${1:-}" in
  sky)
    skyhome=$LAB_ROOT/skyhome
    test -f "$skyhome/.kube/config"
    "${unit[@]}" --unit=oc-qualification-api --working-directory="$skyhome" \
      --setenv="HOME=$skyhome" --setenv="KUBECONFIG=$skyhome/.kube/config" \
      --setenv="PATH=$LAB_ROOT/skyenv/bin:/usr/local/bin:/usr/bin:/bin" \
      --setenv=SKYPILOT_DISABLE_USAGE_COLLECTION=1 --setenv=SKYPILOT_DISABLE_UPDATE_CHECK=1 \
      --property=TemporaryFileSystem=/dev/shm:mode=1777,size=64M --property=TimeoutStopSec=20s \
      "$LAB_ROOT/skyenv/bin/sky" api start --foreground --host 127.0.0.1
    ;;
  model)
    "${unit[@]}" --unit=oc-fixture --working-directory="$PWD" /usr/bin/python3 -I -B "$PWD/fixture.py"
    ;;
  gateway|observe|cli)
    export HOME="$LAB_ROOT/$profile-home" OPENCLAW_STATE_DIR="$LAB_ROOT/$profile-state"
    export OPENCLAW_CONFIG_PATH="$OPENCLAW_STATE_DIR/openclaw.json"
    export PATH=/usr/local/bin:/usr/bin:/bin
    cd "$host"
    if [[ "$1" == cli ]]; then
      shift
      exec node node_modules/openclaw/openclaw.mjs "$@"
    fi
    envs=(--setenv="HOME=$HOME" --setenv="OPENCLAW_STATE_DIR=$OPENCLAW_STATE_DIR"
          --setenv="OPENCLAW_CONFIG_PATH=$OPENCLAW_CONFIG_PATH" --setenv="PATH=$PATH")
    if [[ "$1" == observe ]]; then
      "${unit[@]}" --unit=oc-approval-observer --working-directory="$host" "${envs[@]}" \
        --property=IPAddressDeny=any --property=IPAddressAllow=localhost \
        /usr/local/bin/node "$host/approval_listener.mjs"
    else
      ip=${2:?private lab gateway IPv4}
      networks=(--property=IPAddressDeny=any --property=IPAddressAllow=127.0.0.0/8
                --property=IPAddressAllow=::1/128 --property="IPAddressAllow=$ip/32")
      for ctx in swift spare; do
        subnet=$(sudo docker network inspect "k3d-oc-$ctx" | jq -er '.[0].IPAM.Config[0].Subnet')
        networks+=(--property="IPAddressAllow=$subnet")
      done
      "${unit[@]}" --unit=oc-test-gateway --working-directory="$host" "${envs[@]}" \
        "${networks[@]}" --setenv=npm_config_offline=true \
        /usr/local/bin/node "$host/node_modules/openclaw/openclaw.mjs" gateway run
    fi
    ;;
  *) echo 'Expected sky, model, gateway, observe or cli' >&2; exit 2 ;;
esac
