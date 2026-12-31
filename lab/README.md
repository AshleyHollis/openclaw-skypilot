# Disposable OpenClaw lab

Use a fresh Linux x64 VM without personal mounts, cloud credentials, pre-existing kubeconfigs or external clients. The rehearsal used Ubuntu 24.04, Python 3.12 with venv, Node 24.24.0 in `/usr/local/bin`, npm, systemd, cgroup v2, Docker, k3d 5.9.0, kubectl, Git, jq, curl, tar, OpenSSH, rsync, socat, netcat-openbsd, zstd, four vCPUs, 6 GiB of memory, swap and a 50 GiB disk. Have passwordless sudo for lab setup. Use a private address reachable from both disposable Docker networks. Allow time for one cold start, several minutes for bundle installation and additional time for idle release. Check disk, swap and CPU pressure.

## Prepare

Copy the source tree without state or Git metadata to `~/source` as the unprivileged lab user. Put a verified OpenClaw 2026.12.22 host archive in `~/setup/openclaw.tgz`. Match the package receipt, version and build commit before using it. Run these steps only once per fresh VM. Supply the VM's private IPv4 in `ip`.

```bash
set -euo pipefail
umask 077
: "${ip:?private lab IP}"
mkdir -p ~/setup ~/evidence ~/gateway/sky-plugin
cd ~/source
bash scripts/package.sh ~/candidate-out
cp -R lab ~/lab
cp bridge/bootstrap.py ~/lab/
cp lab/approval_listener.mjs ~/gateway/
python3 -m venv ~/skyenv
~/skyenv/bin/python -m pip install -r bridge/requirements.txt
cd ~/gateway
npm init -y
npm install --ignore-scripts --no-fund --no-audit --omit=dev ~/setup/openclaw.tgz
tar xzf ~/candidate-out/*.tgz --strip-components=1 -C ~/gateway/sky-plugin
bash ~/lab/clusters.sh "$ip"
bash ~/lab/image.sh
bash ~/lab/services.sh sky
```

Keep `admin.yaml` and the two temporary kubeconfigs private. Only the lab operator uses them. The SkyPilot account has two scoped tokens. To refresh the 12-hour tokens, first finish all sessions, stop the Gateway and API, then run `python3 -I ~/lab/authorize.py "$ip" ~/skyhome` and restart both services. The Gateway's service manager denies public network routes. Confirm the VM enforces the systemd IP restrictions and k3s network policies. Confirm both imported image IDs match.

```bash
in_sky_home() (
  source ~/skyenv/bin/activate
  export LAB_ROOT="$HOME" HOME="$HOME/skyhome"
  export SKYPILOT_DISABLE_USAGE_COLLECTION=1 SKYPILOT_DISABLE_UPDATE_CHECK=1
  export KUBECONFIG="$HOME/.kube/config"
  cd "$HOME"
  "$@"
)
in_sky_home sky api status
in_sky_home sky check kubernetes
bash ~/lab/services.sh model
python3 -I ~/lab/make_gateway.py
bash ~/lab/services.sh cli config validate --json
bash ~/lab/services.sh gateway "$ip"
```

Check `sky check` sees Kubernetes only. Wait for Gateway health. No model account is needed. The loopback fixture chooses deterministic tool requests. The actual Gateway, remote tools, workspace sync, SkyPilot API and pods run normally. Keep turn transcripts restricted to this synthetic project.

## Exercise one chat

```bash
chat() { python3 -I ~/lab/chat.py first "$@"; }
chat create
chat dispatch
chat repair
chat history
chat show
```

Wait for the assistant's final message in history. Require a remote edit and passing test, the real worker hostname and UID 1000. While active, run `python3 -I ~/lab/snapshot.py ~/setup/chat-first.json k3d-oc-swift` using the actual chosen context. The snapshot checks the remote managed path, pod identity, environment names and cgroup usage. Run `node ~/lab/failures.mjs second` only while another lease is held. Expect a capacity refusal.

Allow idle release. Check `chat show` for reclaimed and confirm the automatic release in the Gateway journal. Compare `sum.cjs` in the chat worktree with the original calculator directory. Only the former should contain the uncommitted addition. Check both namespaces and the API with `in_sky_home python -I -B "$HOME/lab/audit.py" --clean`. Run `chat resume` and check history and a new pod UID. While the chat is idle on an active worker, use `chat spare` or `chat swift` to move to the other cluster. Check the source disappears before a new worker serves the same edit. Use `chat reclaim` for a deliberate release.

For an offline preferred cluster, stop **only** the disposable `oc-swift` cluster with `sudo k3d cluster stop oc-swift` before a fresh dispatch. Confirm the second context was used. Restart the lab cluster before the final audit. For an interrupted tool, start from a saved edit, refresh `chat show`, capture a fresh snapshot to a private file and run the snapshot command again with `--interrupt previous.json` in a second terminal. Immediately send `chat interrupt --snapshot previous.json`. This terminates the selected synthetic node after the unique probe marker appears. Do not infer recovery of unacknowledged edits. Confirm the Gateway reports interruption and the original checkpoint survives.

In an empty lab run `node ~/lab/failures.mjs quota` for the over-quota probe. The other failure scenarios can incur real local launches. The lost-response probe exits with status 77 on purpose. Capture it before running recovery.

```bash
rc=0
in_sky_home python -I -B "$HOME/lab/lose_response.py" > ~/evidence/lost.log || rc=$?
test "$rc" -eq 77
node ~/lab/recover.mjs
```

Verify the original request ID, one launch and one teardown. Re-run the clean audit after every test. Stop on unresolved leases.

## Native Codex

Stop the previous Gateway after a clean audit. Start a separate empty profile. Keep the API and loopback fixture running.

```bash
sudo systemctl stop oc-test-gateway
export PROFILE=codex
mkdir -p ~/codex-home ~/codex-state
bash ~/lab/services.sh cli plugins install --pin --accept-capabilities npm:@openclaw/codex@2026.12.22
python3 -I ~/lab/codex_gateway.py
bash ~/lab/services.sh gateway "$ip"
```

After startup, run `bash ~/lab/services.sh observe` and verify the approval observer is connected. Use `python3 -I ~/lab/chat.py native create`, then `dispatch` and `codex` with the same name. Inspect the pending plugin approval using the isolated CLI. Verify the full request, synthetic session, remote node and workspace. Only then use `bash ~/lab/services.sh cli gateway call plugin.approval.resolve --admin --json --params '{"id":"<verified request id>","decision":"allow-once"}'`. No automatic approval occurs. Require a passing remote test in history and inspect the saved edit after the idle sweep.

## Finish

Require a clean audit and confirm every journal entry is closed. Stop the active transient lab units (approval observer, test Gateway, fixture and qualification API) with systemctl. Save only scrubbed measurements and synthetic transcripts. Destroy the disposable VM or retire its lab clusters and credentials. Keep lease state and exact resource handles until every resource is accounted for.
