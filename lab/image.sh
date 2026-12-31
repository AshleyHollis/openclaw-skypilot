#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")"
test "$PWD" = "$HOME/lab"
image=oc-sky-lab:0.5
build=$(mktemp -d "$PWD/.image.XXXXXXXX")
cp worker.Dockerfile "$build/Dockerfile"
cp bootstrap.py "$build/bootstrap.py"
sudo env DOCKER_BUILDKIT=0 docker build -t "$image" "$build"
sudo docker save "$image" > "$build/image.tar"
for name in swift spare; do
    node=k3d-oc-$name-server-0
    sudo docker exec -i "$node" ctr -n k8s.io images import - < "$build/image.tar"
    sudo docker exec "$node" crictl inspecti "$image" | jq -e '.status.id'
done
unlink "$build/image.tar"
unlink "$build/Dockerfile"
unlink "$build/bootstrap.py"
rmdir "$build"
