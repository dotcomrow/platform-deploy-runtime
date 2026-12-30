import assert from 'node:assert/strict';
import test from 'node:test';
import { nativeRelease } from '../dist/native-release.js';
import { mfeRelease, planCmsRelease, readCmsReleaseRows, readMfeSource } from '../dist/mfe-release.js';

const request_id = '9f778b0e-1219-4ab7-8c7e-a1f0bbdd7e48';
const app = {
  app_key: 'internal', keycloak_realm: 'internal',
  production_hostname: 'internal.example.test', preview_hostname: 'preview.example.test',
};
const profile = (channel) => ({
  app: 'internal', release_channel: channel,
  flutter: { app_host: channel === 'production' ? app.production_hostname : app.preview_hostname },
  ios: { client: 'flutter' },
  android: { track: 'internal', production_publish_track: 'production' },
  windows: { client: 'flutter' },
});

test('native test batch dispatches TestFlight, signed Android, and Windows independently', async () => {
  const calls = [];
  const result = await nativeRelease({ mode: 'batch', channel: 'preview', request_id }, app,
    async () => profile('preview'), async (path, body) => {
      if (!body) return { statusCode: 200, payload: { workflow_runs: [] } };
      calls.push([path, body]);
      if (path.includes('google-play')) {
        return { statusCode: 502, payload: {} };
      }
      return { statusCode: 200, payload: { workflow_run_id: calls.length } };
    }, {});
  assert.deepEqual(calls.map(([, body]) => body.ref), ['prod', 'prod', 'prod']);
  assert.equal(calls.find(([path]) => path.includes('apple-vault'))[1].inputs.mode, 'testflight');
  const android = calls.find(([path]) => path.includes('google-play'))[1].inputs;
  assert.equal(android.mode, 'sign');
  assert.equal(android.publish_production, undefined);
  assert.deepEqual(result.batch.map(({ store, error }) => [store, Boolean(error)]), [
    ['ios', false], ['android', true], ['windows', false],
  ]);
});

test('Production batch sends an opted-in Android upload to the public track', async () => {
  const calls = new Map();
  const result = await nativeRelease({ mode: 'production-batch', channel: 'production', request_id }, app,
    async () => profile('production'), async (path, body) => {
      if (!body) return { statusCode: 200, payload: { workflow_runs: [] } };
      calls.set(path.split('/').at(-2), body);
      return { statusCode: 200, payload: { workflow_run_id: calls.size } };
    }, {});
  assert.equal(result.batch.length, 3);
  assert.equal(calls.get('apple-production-vault-access.yml').inputs.mode, 'app-store');
  assert.equal(calls.get('google-play-release.yml').inputs.publish_production, true);
  assert.equal(calls.get('windows-store-package.yml').inputs.release_channel, 'production');
});

test('external iOS test builds use the reviewed shared TestFlight workflow', async () => {
  const externalApp = { ...app, app_key: 'research', keycloak_realm: 'external' };
  const productionProfile = { ...profile('production'), app: 'research', android: undefined, windows: undefined };
  const result = await nativeRelease({ mode: 'batch', channel: 'production', request_id }, externalApp,
    async () => productionProfile, async (path, body) => {
      if (!body) return { statusCode: 200, payload: { workflow_runs: [] } };
      assert.match(path, /apple-store-release[.]yml/);
      assert.equal(body.inputs.mode, 'upload-testflight');
      return { statusCode: 200, payload: { workflow_run_id: 3 } };
    }, {});
  assert.equal(result.batch[0].run.mode, 'testflight');
});

test('native release denies unreviewed hosts and production batch on Preview', async () => {
  const never = () => assert.fail('Unexpected GitHub request');
  const wrongHost = { ...profile('preview'), flutter: { app_host: app.production_hostname } };
  assert.deepEqual(
    await nativeRelease({ mode: 'list', channel: 'preview' }, app, async () => wrongHost, never, {}),
    { options: [], store: null, runs: [] },
  );
  await assert.rejects(
    nativeRelease({ mode: 'production-batch', channel: 'preview', request_id }, app,
      async () => profile('preview'), never, {}),
    { status: 400 },
  );
});

test('managed iOS dispatch follows the saved hostname for each app and channel after a rename', async () => {
  const savedApp = {
    app_key: 'different-app', keycloak_realm: 'external',
    preview_hostname: 'renamed-preview.example.test', production_hostname: 'renamed.example.test',
  };
  const read = async path => {
    const channel = path.endsWith('production.json') ? 'production' : 'preview';
    return { app: savedApp.app_key, release_channel: channel, ios: { app_host_source: 'directus' } };
  };
  const sent = [];
  const github = async (path, body) => {
    if (!body) return { statusCode: 200, payload: { workflow_runs: [] } };
    assert.match(path, /apple-store-release[.]yml/);
    sent.push(JSON.parse(body.inputs.app_context));
    return { statusCode: 200, payload: { workflow_run_id: sent.length } };
  };
  for (const channel of ['preview', 'production']) {
    await nativeRelease({ mode: 'build', channel, store: 'ios', request_id }, savedApp, read, github, {});
  }
  assert.deepEqual(sent, [
    { version: 1, app: savedApp.app_key, channel: 'preview', host: savedApp.preview_hostname },
    { version: 1, app: savedApp.app_key, channel: 'production', host: savedApp.production_hostname },
  ]);
  for (const preview_hostname of [null, 'https://preview.example.test', 'preview.example.test\n']) {
    const result = await nativeRelease({ mode: 'list', channel: 'preview' }, { ...savedApp, preview_hostname }, read,
      () => assert.fail('Invalid Preview configuration must not dispatch'), {});
    assert.deepEqual(result.options, []);
  }
});

const module = 'mfe-example';
const sha = '123456789abc' + '2'.repeat(28);
const version = 'sha-123456789abc';
const registry = new URL('https://registry.example.test');
const manifest_url = registry.origin + '/assets/mfe-example/manifest.json';
const source = readMfeSource(module, { [module]: { repository: 'dotcomrow/example', registry_target_input: true } });
const run = { id: 10, head_branch: 'prod', event: 'workflow_dispatch', display_title: 'Publish',
  status: 'completed', conclusion: 'success', head_sha: sha };
const github = async () => ({ statusCode: 200, payload: { workflow_runs: [run] } });
const registryRelease = (channel) => ({
  module_key: module, module_version: version, channel, manifest_url, release: { sha },
});

test('MFE rollout requires a matching exact GitHub commit in each requested registry channel', async () => {
  const input = { module_key: module, mode: 'rollout', run_id: 10, destination: 'both' };
  await assert.rejects(mfeRelease(input, source, registry, {
    github,
    readRegistry: async (_, __, channel) => channel === 'preview' ? registryRelease(channel) : null,
    activate: () => assert.fail('Must promote exact version before changing production CMS'),
  }), { status: 409 });
  await assert.rejects(mfeRelease(input, source, registry, {
    github,
    readRegistry: async (_, __, channel) => ({ ...registryRelease(channel), release: { sha: 'f'.repeat(40) } }),
    activate: () => assert.fail('Must never update CMS for a mismatched SHA'),
  }), { status: 409 });
  const result = await mfeRelease(input, source, registry, {
    github,
    readRegistry: async (_, __, channel) => registryRelease(channel),
    activate: async (releases) => ({ channels: releases.map(release => release.channel) }),
  });
  assert.deepEqual(result, { module_version: version, channels: ['preview', 'prod'] });
});

test('CMS rollout plans every matching reference in the selected release channel', () => {
  const block = {
    id: 'one', status: 'published', release_channel: 'preview', module_key: 'mfe-generic-remote',
    props_json: { registryKey: module, version: 'sha-older', pageOption: 'preserve' },
  };
  const plan = planCmsRelease(module, {
    module_version: version, manifest_url, channel: 'preview', sha,
  }, registry, [
    block,
    { ...block, id: 'two', status: 'draft', props_json: { registry_key: module } },
    { ...block, id: 'three', release_channel: 'prod' },
    { ...block, id: 'four', status: 'archived' },
    { ...block, id: 'five', props_json: { registryKey: 'mfe-elsewhere' } },
  ]);
  assert.deepEqual(plan.map(({ id }) => id), ['one', 'two']);
  assert.deepEqual(plan[0].props_json, {
    registryKey: module, version, manifestUrl: manifest_url, registryUrl: registry.origin,
    channel: 'preview', pageOption: 'preserve',
  });
});


test('MFE CMS references paginate by offset over UUID-sorted pages', async () => {
  const rows = [{
    id: '00000000-0000-4000-8000-000000000001',
    status: 'published',
  }, {
    id: '00000000-0000-4000-8000-000000000002',
    status: 'draft',
  }];
  const offsets = [];
  const result = await readCmsReleaseRows(async (offset, limit) => {
    offsets.push(offset);
    assert.equal(limit, 100);
    return rows.slice(offset, offset + 1);
  });
  assert.deepEqual(offsets, [0, 1, 2]);
  assert.deepEqual(result, rows);
  await assert.rejects(readCmsReleaseRows(async () => rows), { status: 502 });
});
