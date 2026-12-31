# Only tools. The Gateway supplies the exact OpenClaw runtime after allocation.
FROM node:24.24.0-bookworm-slim
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates curl git openssh-client openssh-server patch rsync zstd tar \
    wget netcat-openbsd gcc pciutils python3 python3-venv procps util-linux \
    && rm -f /etc/ssh/ssh_host_* && rm -rf /var/lib/apt/lists/*
# Match SkyPilot's Kubernetes runtime, including its Ray and pydantic-core pins.
RUN python3 -m venv /root/skypilot-runtime \
    && /root/skypilot-runtime/bin/pip install --no-cache-dir uv==0.14.0 \
    && mkdir -p /root/.local/bin \
    && ln -s /root/skypilot-runtime/bin/uv /root/.local/bin/uv \
    && /root/.local/bin/uv pip install --no-cache -p /root/skypilot-runtime/bin/python \
       'ray[default]==2.56.1' 'pydantic-core==2.41.1' 'skypilot[kubernetes,remote]==0.15.0'
# The stock image's unprivileged "node" account runs the enrolled worker.
RUN test "$(id -u node)" = 1000 && node --version && git --version
COPY bootstrap.py /opt/oc-node/bootstrap.py
RUN chmod 0444 /opt/oc-node/bootstrap.py \
    && setpriv --reuid=1000 --regid=1000 --clear-groups --no-new-privs \
       /usr/bin/python3 -I -c 'import runpy; runpy.run_path("/opt/oc-node/bootstrap.py")'
