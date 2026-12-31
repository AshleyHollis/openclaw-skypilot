"""Issue a short-lived server kubeconfig from the two disposable k3d clusters."""
import ipaddress
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def run(*args, payload=None):
    return subprocess.run(args, input=payload, text=True, stdout=subprocess.PIPE,
                          check=True).stdout


def main():
    os.umask(0o077)
    gateway = ipaddress.IPv4Address(sys.argv[1])
    if not gateway.is_private or gateway.is_loopback:
        raise ValueError("Supply the disposable Gateway's private address")
    spec = (ROOT / 'namespace.yaml').read_text().replace('GATEWAY_IP', str(gateway))
    config = dict(apiVersion='v1', kind='Config', clusters=[], contexts=[], users=[])
    for name in ('oc-swift', 'oc-spare'):
        ctx = 'k3d-' + name
        admin = run('sudo', 'k3d', 'kubeconfig', 'get', name)
        view = json.loads(run('kubectl', '--kubeconfig=/dev/stdin', 'config', 'view',
                              '--minify', '--flatten', '--raw', '-o', 'json', payload=admin))
        if view['current-context'] != ctx or not view['clusters'][0]['cluster']['server'].startswith('https://127.0.0.1:'):
            raise RuntimeError("Expected a local lab API")
        command = ['kubectl', '--kubeconfig', str(ROOT / 'admin.yaml'), '--context', ctx]
        server = run(*command, 'config', 'view', '--minify', '-o', 'jsonpath={.clusters[0].cluster.server}')
        if server != view['clusters'][0]['cluster']['server']:
            raise RuntimeError("Wrong lab kubeconfig")
        run(*command, 'apply', '-f', '-', payload=spec)
        token = run(*command, '-n', 'oc-sky-lab', 'create', 'token', 'sky-server', '--duration=12h').strip()
        config['clusters'].append(view['clusters'][0])
        config['users'].append(dict(name=ctx, user=dict(token=token)))
        config['contexts'].append(dict(name=ctx, context=dict(
            cluster=view['clusters'][0]['name'], user=ctx, namespace='oc-sky-lab')))
    config['current-context'] = config['contexts'][0]['name']
    home = Path(sys.argv[2]).resolve()
    for subdir in ['.kube', '.sky']:
        (home / subdir).mkdir(mode=0o700, parents=True, exist_ok=True)
    (home / '.kube/config').write_text(json.dumps(config))
    (home / '.sky/config.yaml').write_bytes((ROOT / 'config.yaml').read_bytes())


if __name__ == '__main__':
    main()
