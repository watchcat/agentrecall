"""Offline tests for BrainDump release packaging, staging, manifests, and credential preservation (R01-R05).

Uses only synthetic credentials and mocks; never accesses the live cluster or repository .env.
"""
import base64
import contextlib
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import types
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'deploy-k8s.sh'
TOKEN = 't' * 64
CURSOR = 'c' * 64
BD_TOKEN = 'b' * 64
BD_LOGIN = bytes(range(32)).hex()


def load_deploy_module():
    module = types.ModuleType('deploy_braindump_under_test')
    code = SCRIPT.read_text().split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
    exec(compile(code, str(SCRIPT), 'exec'), module.__dict__)
    return module


class BrainDumpReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.deploy = load_deploy_module()
        self.bd = self.deploy.braindump_module()
        self.sem = self.deploy.semantic_module(ROOT)
        self.raw = {
            'AGENTRECALL_SSH': 'root@192.0.2.10',
            'AGENTRECALL_DOMAIN': 'memory.all-your-base.net',
            'AGENTRECALL_IMAGE': 'agentrecall:test-native-v2',
            'AGENTRECALL_IMAGE_CONFIG_DIGEST': 'sha256:' + 'a' * 64,
            'AGENTRECALL_MODEL_IMAGE': 'agentrecall:test-model-v1',
            'AGENTRECALL_MODEL_IMAGE_CONFIG_DIGEST': 'sha256:' + 'd' * 64,
            'AGENTRECALL_REPLICA_ID': 'cloud-k3s-1',
            'AGENTRECALL_MCP_TOKEN': TOKEN,
            'AGENTRECALL_CURSOR_HMAC_SECRET': CURSOR,
            'AGENTRECALL_OWNER_ID': 'cloud-mcp',
            'AGENTRECALL_CLIENT_ID': 'cloud-mcp',
            'AGENTRECALL_NAMESPACES': 'shared',
            'AGENTRECALL_SCOPES': 'memory:read,memory:write,memory:delete',
            'AGENTRECALL_BRAINDUMP_IMAGE': 'braindump:test-companion-v1',
            'AGENTRECALL_BRAINDUMP_IMAGE_CONFIG_DIGEST': 'sha256:' + 'e' * 64,
            'AGENTRECALL_BRAINDUMP_MCP_TOKEN': BD_TOKEN,
            'AGENTRECALL_BRAINDUMP_LOGIN_SECRET': BD_LOGIN,
            'AGENTRECALL_BRAINDUMP_OWNER_ID': 'jacob',
            'AGENTRECALL_BRAINDUMP_CLIENT_ID': 'braindump-operator',
            'AGENTRECALL_BRAINDUMP_NAMESPACES': 'hermes,shared',
        }
        self.env_file = self.home / 'private.env'
        self.write_env(self.raw)

    def write_env(self, values):
        self.env_file.write_text('\n'.join(k + '=' + v for k, v in values.items()) + '\n')
        self.env_file.chmod(0o600)

    def base_state(self, cfg, include_operator=False, include_companion=False):
        base_records = self.deploy.base_credential_records(cfg)
        records = list(base_records)
        if include_operator and cfg.get('BRAINDUMP_CREDENTIAL'):
            records.append(cfg['BRAINDUMP_CREDENTIAL'])
        secret = {
            'apiVersion': 'v1', 'kind': 'Secret', 'type': 'Opaque',
            'metadata': {'name': 'agentrecall-runtime', 'namespace': 'agentrecall',
                         'labels': {'app': 'agentrecall'}, 'uid': 'uid-preserved-1234'},
            'data': {
                'tokens.json': base64.b64encode(json.dumps(records, separators=(',', ':')).encode()).decode(),
                'cursor-key': base64.b64encode(cfg['CURSOR_HMAC_SECRET'].encode()).decode(),
            },
        }
        env = [
            {'name': 'AGENTRECALL_REPLICA_ID', 'value': cfg['REPLICA_ID']},
            {'name': 'AGENTRECALL_DATABASE_PATH', 'value': '/state/data/cloud.duckdb'},
            {'name': 'AGENTRECALL_ROLE', 'value': 'cloud'},
            {'name': 'AGENTRECALL_ALLOWED_HOSTS', 'value': cfg['DOMAIN']},
        ]
        if include_companion:
            env.append({'name': 'AGENTRECALL_BRAINDUMP_API_ENABLED', 'value': 'true'})
        return {
            'nodes': {'items': [{'status': {'nodeInfo': {'architecture': 'amd64', 'operatingSystem': 'linux'},
                                            'conditions': [{'type': 'Ready', 'status': 'True'}]}}]},
            'issuer': {'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}},
            'namespace': {'metadata': {'labels': {'app': 'agentrecall'}}},
            'pvc': {'metadata': {'labels': {'app': 'agentrecall'}}, 'status': {'phase': 'Bound'},
                    'spec': {'storageClassName': 'local-path', 'accessModes': ['ReadWriteOnce'],
                             'resources': {'requests': {'storage': '5Gi'}}}},
            'secret': secret,
            'certificate': None,
            'service': {'metadata': {'labels': {'app': 'agentrecall'}},
                        'spec': {'type': 'ClusterIP', 'selector': {'app': 'agentrecall'}}},
            'ingress': None,
            'deployment': {'metadata': {'labels': {'app': 'agentrecall'}, 'generation': 1},
                           'status': {'replicas': 1, 'updatedReplicas': 1, 'readyReplicas': 1,
                                      'availableReplicas': 1, 'observedGeneration': 1},
                           'spec': {'replicas': 1, 'strategy': {'type': 'Recreate'}, 'template': {'spec': {
                               'containers': [{'name': 'agentrecall', 'image': cfg['IMAGE'], 'env': env}],
                               'volumes': [
                                   {'name': 'agentrecall-data', 'persistentVolumeClaim': {'claimName': 'agentrecall-data'}},
                                   {'name': 'runtime-credentials', 'secret': {'secretName': 'agentrecall-runtime'}},
                               ]}}}},
            'replication_secret': None,
            'braindump_deployment': ({'metadata': {'labels': {'app': 'braindump'}, 'generation': 1},
                                      'spec': {'template': {'spec': {'containers': [{'image': cfg.get('BRAINDUMP_IMAGE', 'braindump:v1')}],
                                                                     'volumes': [{'name': 'tmp', 'emptyDir': {}}]}}}}
                                     if include_companion else None),
            'braindump_service': ({'metadata': {'labels': {'app': 'braindump'}},
                                   'spec': {'type': 'ClusterIP', 'selector': {'app': 'braindump'}}}
                                  if include_companion else None),
            'braindump_policy': ({'metadata': {'labels': {'app': 'braindump'}}} if include_companion else None),
            'braindump_secret': (self.bd.companion_secret_manifest(cfg) if include_companion and cfg.get('BRAINDUMP_ENABLED') else None),
        }

    def test_r01_isolated_native_and_companion_contexts_include_only_allowlisted_files_and_exclude_secrets_and_drafts(self):
        native_ctx = self.home / 'native-ctx'
        companion_ctx = self.home / 'companion-ctx'
        native_ctx.mkdir()
        companion_ctx.mkdir()
        native_manifest = self.bd.stage_native_context(ROOT, native_ctx)
        companion_manifest = self.bd.stage_companion_context(ROOT, companion_ctx)

        self.assertTrue({'Cargo.toml', 'Cargo.lock', 'Dockerfile', 'Dockerfile.dockerignore'} <= set(native_manifest))
        self.assertTrue(any(p.startswith('src/') for p in native_manifest))
        self.assertTrue(any(p.startswith('migrations/') for p in native_manifest))
        for path in native_manifest:
            self.assertFalse(path.startswith(('.env', '.git', '.manus', 'apps/', 'tests/', 'tasks/', 'drafts/', 'docs/')))

        self.assertTrue({'Cargo.toml', 'Cargo.lock', 'Dockerfile', '.dockerignore',
                         'static/index.html', 'static/css/app.css',
                         'static/js/app.mjs', 'static/js/state.mjs',
                         'static/fonts/Inter.woff2', 'static/icons.svg', 'static/LICENSES.md'} <= set(companion_manifest))
        for path in companion_manifest:
            self.assertFalse(path.startswith(('.env', '.git', '.manus', 'tests/', 'target/', 'node_modules/')))

        # Refuses non-empty destination or symlinks inside inputs
        with self.assertRaises(ValueError):
            self.bd.stage_companion_context(ROOT, companion_ctx)

        fake_root = self.home / 'fake-repo'
        (fake_root / 'apps/braindump/src').mkdir(parents=True)
        (fake_root / 'apps/braindump/static').mkdir(parents=True)
        for name in ('Cargo.toml', 'Cargo.lock', 'Dockerfile', '.dockerignore'):
            (fake_root / 'apps/braindump' / name).write_text('ok\n')
        (fake_root / 'apps/braindump/src/lib.rs').symlink_to('/etc/hosts')
        bad_ctx = self.home / 'bad-ctx'
        bad_ctx.mkdir()
        with self.assertRaises(ValueError):
            self.bd.stage_companion_context(fake_root, bad_ctx)

    def test_r01_immutable_image_tags_and_config_digests_reject_latest_and_reused_secrets(self):
        cfg = self.deploy.configuration(self.raw, with_braindump=True)
        self.assertTrue(cfg['BRAINDUMP_ENABLED'])
        self.assertEqual(cfg['BRAINDUMP_IMAGE'], 'braindump:test-companion-v1')
        self.assertEqual(cfg['BRAINDUMP_CREDENTIAL']['client_id'], 'braindump-operator')
        self.assertEqual(cfg['BRAINDUMP_CREDENTIAL']['owner_id'], 'jacob')
        self.assertEqual(cfg['BRAINDUMP_CREDENTIAL']['allowed_namespaces'], ['hermes', 'shared'])

        for override in (
            {'AGENTRECALL_BRAINDUMP_IMAGE': 'braindump:latest'},
            {'AGENTRECALL_BRAINDUMP_IMAGE': 'other:v1'},
            {'AGENTRECALL_BRAINDUMP_IMAGE_CONFIG_DIGEST': 'sha256:not-a-digest'},
            {'AGENTRECALL_BRAINDUMP_MCP_TOKEN': TOKEN},
            {'AGENTRECALL_BRAINDUMP_LOGIN_SECRET': BD_TOKEN},
            {'AGENTRECALL_BRAINDUMP_LOGIN_SECRET': 'a' * 64},  # low byte diversity
            {'AGENTRECALL_BRAINDUMP_LOGIN_SECRET': 'changeme' + '0123456789abcdef' * 4},
            {'AGENTRECALL_BRAINDUMP_CLIENT_ID': 'cloud-mcp'},
            {'AGENTRECALL_BRAINDUMP_OWNER_ID': 'replace-me'},
            {'AGENTRECALL_BRAINDUMP_NAMESPACES': 'shared,other'},
        ):
            with self.assertRaises(self.deploy.DeployError):
                self.deploy.configuration({**self.raw, **override}, with_braindump=True)

    def test_r02_dockerfiles_use_pinned_amd64_digests_nonroot_10001_and_exclude_db_and_models_from_companion(self):
        native_df = (ROOT / 'poc/native-container/Dockerfile').read_text()
        companion_df = (ROOT / 'apps/braindump/Dockerfile').read_text()
        companion_ignore = (ROOT / 'apps/braindump/.dockerignore').read_text()

        builder_pin = 'FROM --platform=linux/amd64 rust:1.100.0-trixie@sha256:1e626a07e55b67d7fe19de7a590519e0cf4b75cf3788b058fa75cf4d599d9b5a'
        runtime_pin = 'FROM --platform=linux/amd64 debian:trixie-slim@sha256:ab3b3c8c5159eebfca4376430132d53c4d425f869c765ecbe47177a030da575d'
        self.assertIn(builder_pin, native_df)
        self.assertIn(runtime_pin, native_df)
        self.assertIn(builder_pin, companion_df)
        self.assertIn(runtime_pin, companion_df)
        self.assertIn('USER 10001:10001', companion_df)
        self.assertIn('cargo build --release --locked', companion_df)
        for forbidden in ('duckdb', 'fastembed', 'onnx', '/models', '/state'):
            self.assertNotIn(forbidden, companion_df.lower().split('#')[0])
        self.assertIn('!Cargo.lock', companion_ignore)
        self.assertIn('!static/**', companion_ignore)

    def test_r03_flags_support_with_braindump_dry_run_and_stage_images_without_network_or_cluster_mutation(self):
        marker = self.home / 'called'
        bin_dir = self.home / 'bin'
        bin_dir.mkdir()
        for tool in ('ssh', 'docker', 'gzip'):
            path = bin_dir / tool
            path.write_text('#!/bin/sh\nprintf called > "' + str(marker) + '"\nexit 99\n')
            path.chmod(0o755)
        env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ.get('PATH', ''))
        for extra_args in (
            ['--profile', 'semantic', '--with-braindump', '--dry-run'],
            ['--profile', 'semantic', '--with-braindump', '--stage-images', '--dry-run'],
        ):
            res = subprocess.run(['bash', str(SCRIPT), '--env-file', str(self.env_file), *extra_args],
                                 cwd=self.home, env=env, text=True, capture_output=True, timeout=15)
            out = res.stdout + res.stderr
            self.assertEqual(res.returncode, 0, out)
            self.assertFalse(marker.exists())
            for secret in (TOKEN, CURSOR, BD_TOKEN, BD_LOGIN):
                self.assertNotIn(secret, out)

        # Live --stage-images with mocked Remote: stages absent images and runs smoke Job, never applies workload/ingress/secrets
        cfg = self.deploy.configuration(self.raw, 'semantic', with_braindump=True)
        state = self.base_state(cfg)
        remote = mock.Mock()
        remote.get.return_value = {'status': {'conditions': [{'type': 'Complete', 'status': 'True'}]}}
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(self.deploy, 'Remote', return_value=remote))
            stack.enter_context(mock.patch.object(self.deploy, 'collect_state', return_value=state))
            stack.enter_context(mock.patch.object(self.deploy, 'validate_dns'))
            stack.enter_context(mock.patch.object(self.deploy, 'stage_image'))
            smoke = stack.enter_context(mock.patch.object(self.deploy, 'stage_semantic_smoke'))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            self.deploy.main(ROOT, ['--env-file', str(self.env_file), '--profile', 'semantic', '--with-braindump', '--stage-images'])
        smoke.assert_called_once()
        for call in remote.run.call_args_list:
            cmd = call.args[0]
            self.assertNotIn('kubectl -n agentrecall apply', cmd)
            self.assertNotIn('patch secret', cmd)

    def test_r04_k3s_manifests_enforce_no_pvc_64mi_256mi_bounds_traefik_only_ingress_and_narrow_network_policies(self):
        cfg = self.deploy.configuration(self.raw, 'semantic', with_braindump=True)
        workload, ingress = self.deploy.render_manifests(ROOT, cfg)
        companion_text = cfg['BRAINDUMP_MANIFEST']
        docs = self.bd.companion_documents(companion_text)
        deployment, service, policy = docs

        # Companion Deployment: no PVC, 64Mi/100m requests, 256Mi/500m limits, nonroot 10001, read-only rootfs
        pod = deployment['spec']['template']['spec']
        container = pod['containers'][0]
        self.assertEqual(container['image'], 'braindump:test-companion-v1')
        self.assertEqual(container['resources'], {
            'requests': {'cpu': '100m', 'memory': '64Mi'},
            'limits': {'cpu': '500m', 'memory': '256Mi'},
        })
        self.assertTrue(container['securityContext']['readOnlyRootFilesystem'])
        self.assertEqual(pod['securityContext']['runAsUser'], 10001)
        self.assertEqual([v['name'] for v in pod['volumes']], ['tmp'])
        self.assertNotIn('persistentVolumeClaim', companion_text)
        env_names = {e['name'] for e in container['env']}
        self.assertTrue({'BRAINDUMP_BIND', 'BRAINDUMP_PUBLIC_ORIGIN', 'BRAINDUMP_UPSTREAM_URL',
                         'BRAINDUMP_LOGIN_SECRET', 'BRAINDUMP_UPSTREAM_TOKEN'} <= env_names)

        # Companion Service & NetworkPolicy
        self.assertEqual(service['spec']['ports'][0]['port'], 8080)
        self.assertEqual(len(policy['spec']['ingress']), 1)
        self.assertEqual(policy['spec']['ingress'][0]['ports'], [{'protocol': 'TCP', 'port': 8080}])
        self.assertEqual(len(policy['spec']['egress']), 2)
        self.assertEqual(policy['spec']['egress'][0], {
            'to': [{'podSelector': {'matchLabels': {'app': 'agentrecall'}}}],
            'ports': [{'protocol': 'TCP', 'port': 8789}],
        })

        # Native workload keeps egress: [] and adds AGENTRECALL_BRAINDUMP_API_ENABLED + narrow braindump->8789 ingress
        self.assertIn('name: AGENTRECALL_BRAINDUMP_API_ENABLED\n              value: "true"', workload)
        self.assertIn('app: braindump', workload)
        self.assertTrue(workload.rstrip().endswith('egress: []'))

        # Public ingress adds only /braindump (Exact) and /braindump/ (Prefix); no /_internal/braindump or /healthz
        self.assertIn('path: /mcp\n            pathType: Exact', ingress)
        self.assertIn('path: /braindump\n            pathType: Exact', ingress)
        self.assertIn('path: /braindump/\n            pathType: Prefix', ingress)
        self.assertNotIn('/_internal/braindump', ingress)
        self.assertNotIn('/healthz', ingress)

    def test_r05_additive_credential_preservation_keeps_prior_records_cursor_key_and_secret_uid_and_refuses_drift(self):
        cfg = self.deploy.configuration(self.raw, 'semantic', with_braindump=True)
        state = self.base_state(cfg, include_operator=False)
        self.deploy.validate_existing(state, cfg)
        self.assertEqual(state['credential_action'], 'add')

        patch = self.bd.credential_patch(state['secret'], cfg)
        self.assertEqual(set(patch['data']), {'tokens.json'})
        after = copy.deepcopy(state['secret'])
        after['data']['tokens.json'] = patch['data']['tokens.json']
        self.bd.validate_patched_secret(state['secret'], after, cfg)

        # UID change or cursor-key mutation is refused
        bad_uid = copy.deepcopy(after)
        bad_uid['metadata']['uid'] = 'different-uid'
        with self.assertRaises(ValueError):
            self.bd.validate_patched_secret(state['secret'], bad_uid, cfg)

        # Already-added matching operator credential classifies as 'unchanged'
        state_with_op = self.base_state(cfg, include_operator=True, include_companion=True)
        self.deploy.validate_existing(state_with_op, cfg)
        self.assertEqual(state_with_op['credential_action'], 'unchanged')

        # Drift in prior record or operator record is refused
        drifted = copy.deepcopy(state_with_op)
        records = json.loads(base64.b64decode(drifted['secret']['data']['tokens.json']))
        records[1]['allowed_namespaces'] = ['shared']
        drifted['secret']['data']['tokens.json'] = base64.b64encode(json.dumps(records).encode()).decode()
        with self.assertRaises(self.deploy.DeployError):
            self.deploy.validate_existing(drifted, cfg)

    def test_r05_existing_opt_in_refuses_implicit_removal_on_later_semantic_invocations(self):
        cfg_enabled = self.deploy.configuration(self.raw, 'semantic', with_braindump=True)
        cfg_disabled = self.deploy.configuration(self.raw, 'semantic', with_braindump=False)
        live_with_braindump = self.base_state(cfg_enabled, include_operator=True, include_companion=True)
        with self.assertRaises(self.deploy.DeployError):
            self.deploy.validate_existing(live_with_braindump, cfg_disabled)


if __name__ == '__main__':
    unittest.main()
