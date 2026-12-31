#!/usr/bin/env bash
# Run only as the unprivileged lab user on a fresh, dedicated Linux VM.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
test "$PWD" = "$HOME/lab"
test ! -e admin.yaml
for item in swift:26443 spare:36443; do
    name="oc-${item%:*}"
    sudo k3d cluster create "$name" -i rancher/k3s:v1.37.4-k3s1 \
      --no-lb --api-port "127.0.0.1:${item#*:}" \
      --kubeconfig-update-default=false --kubeconfig-switch-context=false \
      --k3s-arg '--disable=traefik,servicelb,local-storage@server:*' \
      --k3s-arg '--kubelet-arg=fail-swap-on=false@server:*' --timeout 240s
    sudo k3d kubeconfig get "$name" > "${item%:*}.yaml"
done
KUBECONFIG=swift.yaml:spare.yaml kubectl config view --merge --flatten --raw > admin.yaml
python3 -I authorize.py "${1:?private IPv4 address of this lab VM}" "$HOME/skyhome"
kubectl --kubeconfig admin.yaml config get-contexts -o name
