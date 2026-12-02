"""Explicit BrainDump companion deployment support; standard library only, no live secrets.

Loaded by deploy-k8s.sh. Raises ValueError, which the script maps to DeployError.
Nothing here opens databases, prints secrets or mutates resources by itself.
"""
import base64
import binascii
import copy
import hashlib
import hmac
import json
from pathlib import Path
import re
import shutil

NS = 'agentrecall'
APP = 'braindump'
SECRET_NAME = 'braindump-runtime'
OPERATOR_CLIENT_ID = 'braindump-operator'
OPERATOR_SCOPES = ['memory:delete', 'memory:read', 'memory:write']
OPERATOR_NAMESPACES = ['hermes', 'shared']
API_FLAG = 'AGENTRECALL_BRAINDUMP_API_ENABLED'
NATIVE_ALLOWED_INPUTS = ('Cargo.toml', 'Cargo.lock', 'src', 'migrations',
                         'poc/native-container/Dockerfile', 'poc/native-container/Dockerfile.dockerignore')
COMPANION_ALLOWED_INPUTS = ('Cargo.toml', 'Cargo.lock', 'src', 'static', 'Dockerfile', '.dockerignore')
FORBIDDEN_PARTS = {'.git', '.manus', 'target', 'node_modules', 'tests', 'tasks', 'snapshots', 'credentials'}
IDENT = r'[A-Za-z0-9][A-Za-z0-9_.@-]{0,127}'
PUBLIC_PATHS = {'/braindump': 'Exact', '/braindump/': 'Prefix'}
ROLE_ANCHOR = '            - name: AGENTRECALL_ROLE\n              value: cloud\n'
EGRESS_ANCHOR = '  egress: []\n'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def _printable_secret(value):
    return (isinstance(value, str) and len(value) >= 32 and all(33 <= ord(c) <= 126 for c in value)
            and not value.lower().startswith(('replace', 'changeme', '<')))


def _decode_login(value):
    if re.fullmatch(r'(?:[0-9a-fA-F]{2}){32,}', value):
        return bytes.fromhex(value)
    if re.fullmatch(r'[A-Za-z0-9+/_-]{43,}={0,2}', value):
        padded = value.replace('-', '+').replace('_', '/')
        padded += '=' * (-len(padded) % 4)
        try:
            return base64.b64decode(padded, validate=True)
        except (binascii.Error, ValueError):
            return b''
    return b''


def strong_login_secret(value):
    """Mirror the companion rule: >=256 decoded bits with >=16 distinct byte values."""
    if not _printable_secret(value):
        return False
    lower = value.lower()
    if any(word in lower for word in ('changeme', 'placeholder', 'password', 'secret', 'token', 'admin', 'braindump')):
        return False
    decoded = _decode_login(value)
    return len(decoded) >= 32 and len(set(decoded)) >= 16


def configure(values, cfg, with_braindump=False):
    raw = values.get('AGENTRECALL_WITH_BRAINDUMP', '')
    require(raw in ('', 'true', 'false'), 'AGENTRECALL_WITH_BRAINDUMP must be exactly true or false')
    enabled = bool(with_braindump or raw == 'true')
    cfg.update(BRAINDUMP_ENABLED=enabled, BRAINDUMP_CREDENTIAL=None)
    if not enabled:
        return
    image = values.get('AGENTRECALL_BRAINDUMP_IMAGE', '')
    require(re.fullmatch(r'braindump:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}', image) is not None
            and image.split(':', 1)[1].lower() != 'latest', 'AGENTRECALL_BRAINDUMP_IMAGE must be a unique braindump:tag, not latest')
    digest = values.get('AGENTRECALL_BRAINDUMP_IMAGE_CONFIG_DIGEST', '')
    require(not digest or re.fullmatch(r'sha256:[a-f0-9]{64}', digest) is not None,
            'Invalid AGENTRECALL_BRAINDUMP_IMAGE_CONFIG_DIGEST (use CRI/config digest)')
    token = values.get('AGENTRECALL_BRAINDUMP_MCP_TOKEN', '')
    login = values.get('AGENTRECALL_BRAINDUMP_LOGIN_SECRET', '')
    require(_printable_secret(token), 'Invalid AGENTRECALL_BRAINDUMP_MCP_TOKEN: use a persistent random secret')
    require(strong_login_secret(login), 'Invalid AGENTRECALL_BRAINDUMP_LOGIN_SECRET: use 32+ random bytes as hex or base64')
    others = [cfg.get('MCP_TOKEN'), cfg.get('CURSOR_HMAC_SECRET'), cfg.get('REPLICATION_TOKEN'),
              values.get('AGENTRECALL_CUE_MCP_TOKEN')]
    others = [o for o in others if o]
    require(token != login and token not in others and login not in others, 'BrainDump secrets must be distinct from every other credential')
    cue = cfg.get('CUE_CREDENTIAL')
    token_hash = hashlib.sha256(token.encode()).hexdigest()
    require(not cue or cue['token_hash'] != token_hash, 'BrainDump and Cue credentials must differ')
    owner = values.get('AGENTRECALL_BRAINDUMP_OWNER_ID', '')
    require(re.fullmatch(IDENT, owner) is not None and not owner.lower().startswith('replace'),
            'AGENTRECALL_BRAINDUMP_OWNER_ID must name the existing Hermes owner explicitly')
    client = values.get('AGENTRECALL_BRAINDUMP_CLIENT_ID', OPERATOR_CLIENT_ID)
    require(client == OPERATOR_CLIENT_ID, 'The BrainDump operator client must be exactly ' + OPERATOR_CLIENT_ID)
    require(client != cfg.get('CLIENT_ID') and (not cue or cue['client_id'] != client), 'Operator client must be distinct')
    namespaces = sorted(set(values.get('AGENTRECALL_BRAINDUMP_NAMESPACES', 'hermes,shared').split(',')))
    require(namespaces == OPERATOR_NAMESPACES, 'Approved initial BrainDump namespaces are exactly hermes,shared')
    cfg.update(BRAINDUMP_IMAGE=image, BRAINDUMP_IMAGE_CONFIG_DIGEST=digest, BRAINDUMP_TOKEN=token,
               BRAINDUMP_LOGIN_SECRET=login, BRAINDUMP_CREDENTIAL={
                   'token_hash': token_hash, 'owner_id': owner, 'client_id': OPERATOR_CLIENT_ID,
                   'scopes': list(OPERATOR_SCOPES), 'allowed_namespaces': list(OPERATOR_NAMESPACES), 'active': True})


def companion_cfg(cfg):
    """A view whose IMAGE fields select the companion image for shared image helpers."""
    return dict(cfg, IMAGE=cfg['BRAINDUMP_IMAGE'], IMAGE_CONFIG_DIGEST=cfg['BRAINDUMP_IMAGE_CONFIG_DIGEST'])


# ---------------------------------------------------------------- build contexts

def _refuse_unsafe(path, base):
    relative = path.relative_to(base)
    require(not path.is_symlink(), 'Build input is a symlink: ' + str(relative))
    require(not path.name.startswith('.env') and not FORBIDDEN_PARTS.intersection(relative.parts),
            'Private or excluded path in build input: ' + str(relative))


def _stage(base, names, destination, rename):
    destination = Path(destination)
    require(destination.is_dir() and not any(destination.iterdir()), 'Build context must be a new empty directory')
    manifest = {}
    for name in names:
        source = base / name
        require(source.exists() and not source.is_symlink(), 'Build input missing or symlinked: ' + name)
        files = [source] if source.is_file() else sorted(source.rglob('*'))
        for item in files:
            _refuse_unsafe(item, base)
            if item.is_dir():
                continue
            target_name = rename(name) if item == source else str(Path(rename(name)) / item.relative_to(source))
            target = destination / target_name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(item, target)
            manifest[target_name] = hashlib.sha256(target.read_bytes()).hexdigest()
    return dict(sorted(manifest.items()))


def stage_native_context(root, destination):
    return _stage(Path(root), NATIVE_ALLOWED_INPUTS, destination,
                  lambda name: Path(name).name if name.startswith('poc/') else name)


def stage_companion_context(root, destination):
    return _stage(Path(root) / 'apps/braindump', COMPANION_ALLOWED_INPUTS, destination, lambda name: name)


# ---------------------------------------------------------------- manifests

def render_native_workload(workload, cfg):
    if not cfg.get('BRAINDUMP_ENABLED'):
        return workload
    require(workload.count(ROLE_ANCHOR) == 1 and workload.count(EGRESS_ANCHOR) == 1, 'Unexpected native workload layout')
    workload = workload.replace(ROLE_ANCHOR, ROLE_ANCHOR + '            - name: ' + API_FLAG + '\n              value: "true"\n')
    rule = ('    - from:\n        - podSelector:\n            matchLabels:\n              app: braindump\n'
            '      ports:\n        - protocol: TCP\n          port: 8789\n')
    return workload.replace(EGRESS_ANCHOR, rule + EGRESS_ANCHOR)


def render_ingress(ingress, cfg):
    if not cfg.get('BRAINDUMP_ENABLED'):
        return ingress
    tail = '                  number: 8789\n'
    require(ingress.endswith(tail), 'Unexpected ingress path layout')
    extra = ''
    for path, kind in PUBLIC_PATHS.items():
        extra += ('          - path: ' + path + '\n            pathType: ' + kind + '\n            backend:\n'
                  '              service:\n                name: braindump\n                port:\n                  number: 8080\n')
    return ingress + extra


def render_companion_manifest(root, cfg):
    text = (Path(root) / 'deploy/k3s/braindump.yaml').read_text()
    text = text.replace('__BRAINDUMP_IMAGE__', cfg['BRAINDUMP_IMAGE']).replace('__HOSTNAME__', cfg['DOMAIN'])
    require('__' not in text, 'Unresolved companion manifest placeholder')
    documents = companion_documents(text)
    require([d['kind'] for d in documents] == ['Deployment', 'Service', 'NetworkPolicy'], 'Unexpected companion resources')
    require('persistentVolumeClaim' not in text and 'hostPath' not in text, 'Companion must not mount storage')
    return text


def companion_documents(text):
    body = '\n'.join(line for line in text.splitlines() if not line.startswith('#'))
    return [json.loads(part) for part in body.split('\n---\n') if part.strip()]


def companion_secret_manifest(cfg):
    return {'apiVersion': 'v1', 'kind': 'Secret', 'type': 'Opaque',
            'metadata': {'name': SECRET_NAME, 'namespace': NS, 'labels': {'app': APP}},
            'data': {'login-secret': base64.b64encode(cfg['BRAINDUMP_LOGIN_SECRET'].encode()).decode(),
                     'upstream-token': base64.b64encode(cfg['BRAINDUMP_TOKEN'].encode()).decode()}}


def validate_companion_secret(secret, cfg):
    if secret is None:
        return
    require(cfg.get('BRAINDUMP_ENABLED'), 'Existing BrainDump Secret; refusing implicit removal (use --with-braindump)')
    metadata = secret.get('metadata', {})
    require(metadata.get('name') == SECRET_NAME and metadata.get('labels', {}).get('app') == APP
            and secret.get('type') == 'Opaque', 'Refusing unrelated BrainDump Secret')
    data = secret.get('data', {})
    require(isinstance(data, dict) and set(data) == {'login-secret', 'upstream-token'}, 'Unexpected BrainDump Secret layout')
    try:
        login = base64.b64decode(data['login-secret'], validate=True)
        token = base64.b64decode(data['upstream-token'], validate=True)
    except (TypeError, ValueError):
        raise ValueError('Invalid BrainDump Secret encoding') from None
    require(hmac.compare_digest(login, cfg['BRAINDUMP_LOGIN_SECRET'].encode())
            and hmac.compare_digest(token, cfg['BRAINDUMP_TOKEN'].encode()),
            'Existing BrainDump secrets differ from .env; refusing implicit rotation')


# ---------------------------------------------------------------- credential admission

def normalize_record(record):
    result = dict(record)
    result['scopes'] = sorted(set(result.get('scopes', [])))
    result['allowed_namespaces'] = sorted(set(result.get('allowed_namespaces', [])))
    result.setdefault('active', True)
    return json.dumps(result, sort_keys=True, separators=(',', ':'))


def classify_credentials(actual_records, base_records, cfg):
    """Return 'unchanged' or 'add'; a missing or changed base record is refused.

    base_records are the non-operator records expected from .env. Each one must be present, equal after
    normalization, and is never removed or rotated. Records added outside .env (for example by
    deploy/k3s/client_tokens.py) are allowed and are left untouched by the patch.
    """
    require(isinstance(actual_records, list) and all(isinstance(r, dict) for r in actual_records), 'Existing credential data is invalid')
    operators = [r for r in actual_records if r.get('client_id') == OPERATOR_CLIENT_ID]
    others = [r for r in actual_records if r.get('client_id') != OPERATOR_CLIENT_ID]
    remaining = {}
    for record in others:
        key = normalize_record(record)
        remaining[key] = remaining.get(key, 0) + 1
    for record in base_records:
        key = normalize_record(record)
        require(remaining.get(key, 0) > 0, 'Existing credentials differ from .env; refusing implicit rotation or client removal')
        remaining[key] -= 1
    if not cfg.get('BRAINDUMP_ENABLED'):
        require(not operators, 'Existing BrainDump operator credential; refusing implicit removal (use --with-braindump)')
        return 'unchanged'
    if operators:
        require(len(operators) == 1 and hmac.compare_digest(normalize_record(operators[0]).encode(),
                                                            normalize_record(cfg['BRAINDUMP_CREDENTIAL']).encode()),
                'Existing BrainDump operator credential differs; refusing implicit rotation')
        return 'unchanged'
    return 'add'


def credential_patch(existing_secret, cfg):
    """Merge patch adding only the operator record; prior record bytes, cursor-key and UID are preserved."""
    raw = json.loads(base64.b64decode(existing_secret['data']['tokens.json'], validate=True))
    require(not any(r.get('client_id') == OPERATOR_CLIENT_ID for r in raw), 'Operator credential already present')
    records = raw + [cfg['BRAINDUMP_CREDENTIAL']]
    return {'data': {'tokens.json': base64.b64encode(json.dumps(records, separators=(',', ':')).encode()).decode()}}


def validate_patched_secret(before, after, cfg):
    """Post-patch proof: same UID and cursor key, prior records unchanged, exactly one added operator."""
    require(before['metadata'].get('uid') and before['metadata'].get('uid') == after['metadata'].get('uid'), 'Runtime Secret UID changed')
    require(before['data']['cursor-key'] == after['data']['cursor-key'], 'Cursor key changed')
    old = json.loads(base64.b64decode(before['data']['tokens.json'], validate=True))
    new = json.loads(base64.b64decode(after['data']['tokens.json'], validate=True))
    require(new[:len(old)] == old and len(new) == len(old) + 1
            and normalize_record(new[-1]) == normalize_record(cfg['BRAINDUMP_CREDENTIAL']), 'Unexpected credential change')


# ---------------------------------------------------------------- live-state opt-in preservation

def ingress_paths(ingress):
    return [p for r in (ingress or {}).get('spec', {}).get('rules', []) for p in r.get('http', {}).get('paths', [])]


def native_api_enabled(deployment):
    if not deployment:
        return False
    containers = deployment.get('spec', {}).get('template', {}).get('spec', {}).get('containers', [])
    return any(e.get('name') == API_FLAG and e.get('value') == 'true' for c in containers for e in c.get('env', []))


def preserve_existing_opt_in(state, cfg):
    if cfg.get('BRAINDUMP_ENABLED'):
        return
    live = (state.get('braindump_deployment') or state.get('braindump_service') or state.get('braindump_policy')
            or state.get('braindump_secret') or native_api_enabled(state.get('deployment'))
            or any(p.get('path') in PUBLIC_PATHS for p in ingress_paths(state.get('ingress'))))
    require(not live, 'BrainDump is deployed; refusing implicit removal. Pass --with-braindump or set AGENTRECALL_WITH_BRAINDUMP=true')


def validate_existing(state, cfg):
    preserve_existing_opt_in(state, cfg)
    for key in ('braindump_deployment', 'braindump_service', 'braindump_policy'):
        obj = state.get(key)
        if obj:
            require(obj.get('metadata', {}).get('labels', {}).get('app') == APP, 'Refusing unrelated existing BrainDump resource')
    service = state.get('braindump_service')
    if service:
        require(service['spec'].get('type') == 'ClusterIP' and service['spec'].get('selector') == {'app': APP}, 'Unexpected BrainDump Service identity')
    deployment = state.get('braindump_deployment')
    if deployment:
        pod = deployment['spec']['template']['spec']
        require(not any('persistentVolumeClaim' in v for v in pod.get('volumes', [])), 'BrainDump workload must not mount storage')
    validate_companion_secret(state.get('braindump_secret'), cfg)


def permitted_backend(path):
    """Expected (pathType, service, port) for each allowed public path."""
    if path in PUBLIC_PATHS:
        return PUBLIC_PATHS[path], 'braindump', 8080
    return 'Exact', NS, 8789


def new_image_smoke_job(semantic, cfg):
    """Denied-egress read-only probe of the NEW native image against the existing pinned cache contract."""
    job = semantic.job(cfg, 'agentrecall-image-smoke-' + hashlib.sha256(
        (cfg['IMAGE'] + cfg['IMAGE_CONFIG_DIGEST']).encode()).hexdigest()[:12] + '-' + cfg['MODEL_CONTRACT'][:8], '--probe-offline')
    job = copy.deepcopy(job)
    job['metadata']['annotations']['agentrecall/runtime-image'] = cfg['IMAGE']
    job['spec']['template']['spec']['containers'][0]['image'] = cfg['IMAGE']
    return job
