#!/usr/bin/env python3
"""Manage per-client cloud MCP credentials without restarting the AgentRecall service.

The service re-reads its mounted token file about every five seconds, and kubelet refreshes
that Secret volume in place. This helper therefore only edits the `agentrecall-runtime`
Secret through `kubectl replace`, which is guarded by resourceVersion so a concurrent change
fails instead of being overwritten. Only SHA-256 hashes are stored in the cluster. A new
token is printed once, to stdout, for the operator to copy into the client's secret store.

Usage (run from the repository root, which holds the git-ignored .env):
  python3 deploy/k3s/client_tokens.py add --client-id hermes-office
  python3 deploy/k3s/client_tokens.py list
  python3 deploy/k3s/client_tokens.py revoke --client-id hermes-office
"""

import argparse
import base64
import hashlib
import json
import re
import subprocess
import sys
import uuid
from pathlib import Path

NS = 'agentrecall'
SECRET = 'agentrecall-runtime'
KEY = 'tokens.json'
SCOPES = ('memory:read', 'memory:write', 'memory:delete')
IDENT = re.compile(r'[a-z0-9][a-z0-9._-]{0,62}')
ENV_PATH = Path(__file__).resolve().parents[2] / '.env'


class ClientTokenError(Exception):
    pass


def env_value(name, env_path=ENV_PATH):
    """Read one literal KEY=VALUE from .env without shell expansion."""
    if not env_path.is_file():
        raise ClientTokenError('.env is missing; run from the repository root')
    for line in env_path.read_text().splitlines():
        if line.startswith(name + '='):
            return line.split('=', 1)[1].strip().strip('"').strip("'")
    return ''


def ssh_run(host, command, stdin=None):
    """Run one bounded remote command over SSH with strict batch mode."""
    result = subprocess.run(
        ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', host, command],
        input=stdin, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise ClientTokenError('remote kubectl failed; check SSH access and the Secret name')
    return result.stdout


class SecretStore:
    """Reads and replaces the token records inside the runtime Secret."""

    def __init__(self, host, runner=ssh_run):
        self.host = host
        self.runner = runner

    def read(self):
        secret = json.loads(self.runner(self.host, f'sudo k3s kubectl -n {NS} get secret {SECRET} -o json'))
        try:
            records = json.loads(base64.b64decode(secret['data'][KEY], validate=True))
        except (KeyError, ValueError, TypeError) as error:
            raise ClientTokenError('existing credential data is invalid') from error
        if not isinstance(records, list):
            raise ClientTokenError('existing credential data is invalid')
        return secret, records

    def replace(self, secret, records):
        # metadata.resourceVersion is kept from the read, so kubectl rejects a concurrent edit.
        secret['data'][KEY] = base64.b64encode(
            json.dumps(records, separators=(',', ':')).encode()).decode()
        self.runner(self.host, f'sudo k3s kubectl -n {NS} replace -f -', stdin=json.dumps(secret))


def validate_identity(client_id):
    if not IDENT.fullmatch(client_id):
        raise ClientTokenError('client id must be 1-63 lowercase letters, digits, dots, dashes or underscores')


def parse_list(value, label, allowed=None):
    parts = sorted({part.strip() for part in value.split(',') if part.strip()})
    if not parts:
        raise ClientTokenError(f'{label} must not be empty')
    if allowed is not None:
        unknown = [part for part in parts if part not in allowed]
        if unknown:
            raise ClientTokenError(f'{label} contains unsupported values: {", ".join(unknown)}')
    elif not all(IDENT.fullmatch(part) for part in parts):
        raise ClientTokenError(f'{label} contains an invalid name')
    return parts


def add_client(store, owner_id, client_id, scopes, namespaces):
    validate_identity(client_id)
    if not owner_id:
        raise ClientTokenError('AGENTRECALL_OWNER_ID must be set in .env')
    scope_list = parse_list(scopes, 'scopes', SCOPES)
    namespace_list = parse_list(namespaces, 'namespaces')
    secret, records = store.read()
    if any(record.get('client_id') == client_id for record in records):
        raise ClientTokenError(f"client id '{client_id}' already has a record; revoke it or choose another id")
    token = uuid.uuid4().hex + uuid.uuid4().hex
    records.append({
        'token_hash': hashlib.sha256(token.encode()).hexdigest(),
        'owner_id': owner_id,
        'client_id': client_id,
        'scopes': scope_list,
        'allowed_namespaces': namespace_list,
        'active': True,
    })
    store.replace(secret, records)
    return token


def revoke_client(store, client_id):
    validate_identity(client_id)
    secret, records = store.read()
    revoked = 0
    for record in records:
        if record.get('client_id') == client_id and record.get('active', True):
            record['active'] = False
            revoked += 1
    if not revoked:
        raise ClientTokenError(f"no active record for client id '{client_id}'")
    store.replace(secret, records)
    return revoked


def list_clients(store):
    _, records = store.read()
    return [{
        'client_id': record.get('client_id'),
        'owner_id': record.get('owner_id'),
        'scopes': sorted(record.get('scopes', [])),
        'allowed_namespaces': sorted(record.get('allowed_namespaces', [])),
        'active': bool(record.get('active', True)),
    } for record in records]


def main(argv=None, store=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    add = sub.add_parser('add', help='add one client with its own token')
    add.add_argument('--client-id', required=True)
    add.add_argument('--owner-id', help='owner that holds the shared memory (default: AGENTRECALL_CLIENT_OWNER_ID in .env)')
    add.add_argument('--scopes', default='memory:read,memory:write')
    add.add_argument('--namespaces', default='shared')
    revoke = sub.add_parser('revoke', help='deactivate every active record for one client')
    revoke.add_argument('--client-id', required=True)
    sub.add_parser('list', help='show client records without hashes or tokens')
    args = parser.parse_args(argv)
    try:
        if store is None:
            host = env_value('AGENTRECALL_SSH')
            if not host:
                raise ClientTokenError('AGENTRECALL_SSH must be set in .env')
            store = SecretStore(host)
        if args.command == 'add':
            owner_id = args.owner_id or env_value('AGENTRECALL_CLIENT_OWNER_ID')
            if not owner_id:
                raise ClientTokenError('pass --owner-id or set AGENTRECALL_CLIENT_OWNER_ID in .env (the owner of the shared memory, e.g. jacob)')
            token = add_client(store, owner_id, args.client_id, args.scopes, args.namespaces)
            print(f'Owner {owner_id}, namespaces {args.namespaces}.')
            print(f'Added client {args.client_id}. The service applies it within about a minute, without restart.')
            print(f'Token (shown once, copy it to the client now): {token}')
        elif args.command == 'revoke':
            count = revoke_client(store, args.client_id)
            print(f'Revoked {count} record(s) for client {args.client_id}. Applies within about a minute.')
        else:
            for entry in list_clients(store):
                print(json.dumps(entry, sort_keys=True))
    except ClientTokenError as error:
        print(f'error: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
