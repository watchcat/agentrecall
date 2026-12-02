import base64
import hashlib
import importlib.util
import json
import unittest
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parents[1] / 'deploy' / 'k3s' / 'braindump.py'
spec = importlib.util.spec_from_file_location('braindump', MODULE_PATH)
braindump = importlib.util.module_from_spec(spec)
spec.loader.exec_module(braindump)


def record(client_id, secret, scopes=('memory:read', 'memory:write'), namespaces=('shared',), active=True):
    return {'token_hash': hashlib.sha256(secret.encode()).hexdigest(), 'owner_id': 'jacob',
            'client_id': client_id, 'scopes': list(scopes), 'allowed_namespaces': list(namespaces),
            'active': active}


BASE = [record('cloud-test', 'base-mcp-token-not-real-0000000000'),
        record('cue-cloud', 'cue-token-not-real-000000000000000')]
OPERATOR = record('braindump-operator', 'operator-token-not-real-00000000',
                  scopes=('memory:delete', 'memory:read', 'memory:write'), namespaces=('hermes', 'shared'))
HERMES = record('hermes-local', 'hermes-token-not-real-0000000000')
ENABLED = {'BRAINDUMP_ENABLED': True, 'BRAINDUMP_CREDENTIAL': OPERATOR}
DISABLED = {'BRAINDUMP_ENABLED': False}


def secret_with(records):
    data = base64.b64encode(json.dumps(records).encode()).decode()
    return {'metadata': {'uid': 'uid-1', 'name': 'agentrecall-runtime'},
            'data': {'tokens.json': data, 'cursor-key': base64.b64encode(b'k' * 32).decode()}}


class ClassifyCredentialsTest(unittest.TestCase):
    def test_base_only_adds_operator(self):
        self.assertEqual(braindump.classify_credentials(list(BASE), BASE, ENABLED), 'add')

    def test_record_added_outside_env_is_allowed_and_preserved(self):
        actual = BASE + [HERMES]
        self.assertEqual(braindump.classify_credentials(actual, BASE, ENABLED), 'add')
        patched = braindump.credential_patch(secret_with(actual), dict(ENABLED))
        after = json.loads(base64.b64decode(patched['data']['tokens.json']))
        self.assertEqual(after[:len(actual)], actual)
        self.assertEqual(after[-1], OPERATOR)

    def test_inactive_revoked_record_outside_env_is_allowed(self):
        revoked = record('hot-reload-check', 'revoked-token-not-real-000000', active=False)
        self.assertEqual(braindump.classify_credentials(BASE + [revoked], BASE, DISABLED), 'unchanged')

    def test_extra_records_with_operator_are_unchanged(self):
        self.assertEqual(braindump.classify_credentials(BASE + [HERMES, OPERATOR], BASE, ENABLED), 'unchanged')

    def test_missing_base_record_is_refused_even_with_extras(self):
        with self.assertRaises(ValueError):
            braindump.classify_credentials([BASE[0], HERMES], BASE, ENABLED)

    def test_rotated_base_record_is_refused(self):
        rotated = dict(BASE[1], token_hash=hashlib.sha256(b'rotated').hexdigest())
        with self.assertRaises(ValueError):
            braindump.classify_credentials([BASE[0], rotated, HERMES], BASE, ENABLED)

    def test_changed_base_scope_is_refused(self):
        widened = dict(BASE[0], scopes=['memory:delete', 'memory:read', 'memory:write'])
        with self.assertRaises(ValueError):
            braindump.classify_credentials([widened, BASE[1], HERMES], BASE, ENABLED)

    def test_extra_record_cannot_stand_in_for_a_base_record(self):
        impostor = record('cloud-test-copy', 'impostor-token-not-real-00000000')
        with self.assertRaises(ValueError):
            braindump.classify_credentials([impostor, BASE[1]], BASE, ENABLED)

    def test_base_record_expected_twice_must_be_present_twice(self):
        with self.assertRaises(ValueError):
            braindump.classify_credentials([BASE[0], BASE[1]], [BASE[0], BASE[0], BASE[1]], ENABLED)

    def test_operator_without_braindump_enabled_is_still_refused(self):
        with self.assertRaises(ValueError):
            braindump.classify_credentials(BASE + [OPERATOR], BASE, DISABLED)

    def test_changed_operator_is_still_refused(self):
        changed = dict(OPERATOR, token_hash=hashlib.sha256(b'other').hexdigest())
        with self.assertRaises(ValueError):
            braindump.classify_credentials(BASE + [changed], BASE, ENABLED)


if __name__ == '__main__':
    unittest.main()
