import base64
import hashlib
import importlib.util
import io
import json
import re
import unittest
from unittest import mock
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[1] / 'deploy' / 'k3s' / 'client_tokens.py'
spec = importlib.util.spec_from_file_location('client_tokens', MODULE_PATH)
client_tokens = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client_tokens)


class FakeCluster:
    """Stands in for `kubectl get/replace` over SSH, with resourceVersion conflict checks."""

    def __init__(self, records):
        self.version = 1
        self.records = records
        self.replace_calls = 0

    def runner(self, host, command, stdin=None):
        if command.endswith('get secret agentrecall-runtime -o json'):
            return json.dumps(self.secret_json())
        if command.endswith('replace -f -'):
            incoming = json.loads(stdin)
            if incoming['metadata']['resourceVersion'] != str(self.version):
                raise client_tokens.ClientTokenError('conflict: resourceVersion changed')
            self.records = json.loads(base64.b64decode(incoming['data']['tokens.json']))
            self.version += 1
            self.replace_calls += 1
            return ''
        raise AssertionError('unexpected command: ' + command)

    def secret_json(self):
        data = base64.b64encode(json.dumps(self.records).encode()).decode()
        return {
            'metadata': {'name': 'agentrecall-runtime', 'namespace': 'agentrecall',
                         'resourceVersion': str(self.version)},
            'type': 'Opaque',
            'data': {'tokens.json': data, 'cursor-key': base64.b64encode(b'k' * 32).decode()},
        }


def base_record(client_id='cue-cloud', active=True):
    return {'token_hash': hashlib.sha256(b'base-token-not-real').hexdigest(), 'owner_id': 'jacob',
            'client_id': client_id, 'scopes': ['memory:read', 'memory:write'],
            'allowed_namespaces': ['shared'], 'active': active}


class ClientTokensTest(unittest.TestCase):
    def store(self, records=None):
        cluster = FakeCluster(records if records is not None else [base_record()])
        return cluster, client_tokens.SecretStore('root@example.invalid', runner=cluster.runner)

    def test_add_appends_record_with_hash_and_keeps_existing_records(self):
        cluster, store = self.store()
        token = client_tokens.add_client(store, 'jacob', 'hermes-office', 'memory:read,memory:write', 'shared')
        self.assertRegex(token, re.compile(r'[0-9a-f]{64}'))
        self.assertEqual(len(cluster.records), 2)
        self.assertEqual(cluster.records[0]['client_id'], 'cue-cloud')
        added = cluster.records[1]
        self.assertEqual(added['token_hash'], hashlib.sha256(token.encode()).hexdigest())
        self.assertEqual(added['owner_id'], 'jacob')
        self.assertEqual(added['allowed_namespaces'], ['shared'])
        self.assertTrue(added['active'])
        self.assertNotIn(token, json.dumps(cluster.records))
        self.assertEqual(cluster.replace_calls, 1)

    def test_duplicate_client_id_is_refused_even_when_revoked(self):
        cluster, store = self.store([base_record('hermes-office', active=False)])
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.add_client(store, 'jacob', 'hermes-office', 'memory:read', 'shared')
        self.assertEqual(cluster.replace_calls, 0)

    def test_invalid_identity_scope_and_namespace_are_refused(self):
        _, store = self.store()
        for bad_id in ['Hermes Office', '-x', 'a' * 70, '']:
            with self.subTest(client_id=bad_id), self.assertRaises(client_tokens.ClientTokenError):
                client_tokens.add_client(store, 'jacob', bad_id, 'memory:read', 'shared')
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.add_client(store, 'jacob', 'ok-client', 'memory:admin', 'shared')
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.add_client(store, 'jacob', 'ok-client', 'memory:read', 'Bad Namespace')
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.add_client(store, '', 'ok-client', 'memory:read', 'shared')

    def test_revoke_deactivates_without_deleting_and_second_revoke_fails(self):
        cluster, store = self.store([base_record('hermes-office'), base_record('cue-cloud')])
        self.assertEqual(client_tokens.revoke_client(store, 'hermes-office'), 1)
        self.assertEqual([r['client_id'] for r in cluster.records], ['hermes-office', 'cue-cloud'])
        self.assertFalse(cluster.records[0]['active'])
        self.assertTrue(cluster.records[1]['active'])
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.revoke_client(store, 'hermes-office')

    def test_list_never_prints_hashes_or_tokens(self):
        cluster, store = self.store()
        client_tokens.add_client(store, 'jacob', 'hermes-office', 'memory:read', 'shared')
        output = io.StringIO()
        with redirect_stdout(output):
            entries = client_tokens.list_clients(store)
        rendered = json.dumps(entries)
        self.assertNotIn('token_hash', rendered)
        self.assertEqual([e['client_id'] for e in entries], ['cue-cloud', 'hermes-office'])

    def test_concurrent_change_is_rejected_not_overwritten(self):
        cluster, store = self.store()
        original_read = store.read

        def read_then_change():
            secret, records = original_read()
            cluster.version += 1  # another writer changes the Secret after this read
            return secret, records

        store.read = read_then_change
        with self.assertRaises(client_tokens.ClientTokenError):
            client_tokens.add_client(store, 'jacob', 'hermes-office', 'memory:read', 'shared')
        self.assertEqual(len(cluster.records), 1)

    def test_corrupt_secret_is_refused(self):
        cluster = FakeCluster([])
        bad = cluster.secret_json()
        bad['data']['tokens.json'] = 'not-base64!!'

        def runner(host, command, stdin=None):
            return json.dumps(bad)

        store = client_tokens.SecretStore('root@example.invalid', runner=runner)
        with self.assertRaises(client_tokens.ClientTokenError):
            store.read()

    def env_from(self, values):
        return lambda name, *a, **k: values.get(name, '')

    def test_add_owner_comes_from_flag_or_client_owner_setting_not_legacy_owner(self):
        cluster, store = self.store()
        env = {'AGENTRECALL_OWNER_ID': 'deployment-test', 'AGENTRECALL_CLIENT_OWNER_ID': 'jacob'}
        with mock.patch.object(client_tokens, 'env_value', self.env_from(env)), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(client_tokens.main(['add', '--client-id', 'from-env'], store=store), 0)
            self.assertEqual(client_tokens.main(['add', '--client-id', 'from-flag', '--owner-id', 'alice'], store=store), 0)
        owners = {r['client_id']: r['owner_id'] for r in cluster.records}
        self.assertEqual(owners['from-env'], 'jacob')
        self.assertEqual(owners['from-flag'], 'alice')

    def test_add_without_any_owner_is_refused_and_writes_nothing(self):
        cluster, store = self.store()
        err = io.StringIO()
        with mock.patch.object(client_tokens, 'env_value', self.env_from({'AGENTRECALL_OWNER_ID': 'deployment-test'})), \
                redirect_stdout(io.StringIO()), redirect_stderr(err):
            code = client_tokens.main(['add', '--client-id', 'no-owner'], store=store)
        self.assertEqual(code, 1)
        self.assertIn('AGENTRECALL_CLIENT_OWNER_ID', err.getvalue())
        self.assertEqual(cluster.replace_calls, 0)

    def test_main_prints_token_once_and_reports_errors_on_stderr(self):
        cluster, store = self.store()
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(client_tokens, 'env_value', lambda name, *a, **k: 'jacob'), \
                redirect_stdout(out), redirect_stderr(err):
            code = client_tokens.main(['add', '--client-id', 'hermes-office'], store=store)
        self.assertEqual(code, 0)
        self.assertIn('Token (shown once', out.getvalue())
        with mock.patch.object(client_tokens, 'env_value', lambda name, *a, **k: 'jacob'), \
                redirect_stdout(io.StringIO()), redirect_stderr(err):
            code = client_tokens.main(['add', '--client-id', 'hermes-office'], store=store)
        self.assertEqual(code, 1)
        self.assertIn('already has a record', err.getvalue())


if __name__ == '__main__':
    unittest.main()
