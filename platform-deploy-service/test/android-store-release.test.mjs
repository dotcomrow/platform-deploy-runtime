import assert from "node:assert/strict";
import test from "node:test";
import { storeRelease, isInternalPreviewStoreApp, resolveStoreGitHubApp, storeGitHubHeaders } from "../src/android-store-release.ts";

const id = "89a734a4-68ba-480c-90d5-5321cc53da66";
const listing = (workflow_runs) => ({ statusCode: 200, payload: { workflow_runs } });

test("the store GitHub client sends the required User-Agent for both credential types", () => {
  for (const credential of ["fixture-app-jwt", "fixture-installation-token"]) {
    assert.deepEqual(storeGitHubHeaders(credential), {
      authorization: `Bearer ${credential}`,
      accept: "application/vnd.github+json",
      "user-agent": "Suncoast-Platform-Deploy/1.0",
      "x-github-api-version": "2026-03-10",
    });
  }
});

test("store releases require the exact Internal Preview app", () => {
  const app = { app_key: "internal", keycloak_realm: "internal", preview_hostname: "internal-preview.suncoast.systems" };
  assert.equal(isInternalPreviewStoreApp(app), true);
  assert.equal(isInternalPreviewStoreApp({ ...app, keycloak_realm: "external" }), false);
  assert.equal(isInternalPreviewStoreApp({ ...app, preview_hostname: "internal.suncoast.systems" }), false);
});

test("dispatch fixes repo, ref, app and channel on the server", async () => {
  const result = await storeRelease({ mode: "sign", request_id: id, ref: "other", release_channel: "production" },
    async (path, body) => {
      assert.ok(path.startsWith("/repos/dotcomrow/cloudflare-shell-template-app/actions/workflows/google-play-release.yml/"));
      if (!body) return listing([]);
      assert.deepEqual(body, {ref: "prod", inputs: {app: "internal", release_channel: "preview", mode: "sign", request_id: id}});
      return {statusCode: 200, payload: {workflow_run_id: 150}};
    });
  assert.equal(result.runs[0].id, 150);
  assert.equal(result.runs[0].status, "queued");
});

test("reuses an existing run and refuses a second active build", async () => {
  const mock = async (_path, body) => {
    assert.equal(body, undefined);
    return listing([{ id: 151, display_title: `Play internal/preview upload ${id}`, status: "in_progress" }]);
  };
  assert.equal((await storeRelease({ mode: "upload", request_id: id }, mock)).runs[0].id, 151);
  await assert.rejects(storeRelease({ mode: "sign", request_id: id }, mock), /already active/);
});

test("only lists preview runs with canonical GitHub run links", async () => {
  const result = await storeRelease({mode: "list"}, async () => listing([
    {id: 3, display_title: "Play internal/production upload", status: "completed"},
    {id: 4, display_title: "Play internal/preview build", status: "completed", conclusion: "success", html_url: "https://example.com"},
  ]));
  assert.deepEqual(result.runs.map(run => run.url), ["https://github.com/dotcomrow/cloudflare-shell-template-app/actions/runs/4"]);
});

test("reuses the existing GitHub App when no dedicated values are set", () => {
  const result = resolveStoreGitHubApp([{}, {}, {}], {
    github_app_id: "100", github_app_installation_id: "200", github_app_private_key: "fixture"
  });
  assert.deepEqual(result, { appId: "100", installationId: "200", privateKey: "fixture" });
});

test("an incomplete dedicated GitHub App does not fall back", () => {
  assert.throws(() => resolveStoreGitHubApp([{ value: "900" }, {}, {}], {
    app_id: "100", installation_id: "200", private_key: "fixture"
  }), /not configured/);
});

test("all Preview store workflows receive the server-owned Directus capability snapshot", async () => {
  const config = {
    nativeStore: {
      listings: { "en-US": { private_note: "never forward" } },
      capabilities: { preview: { push_notifications: false, associated_domains: true }, production: { push_notifications: true } },
    },
    deployment_secret: "never forward",
  };
  for (const [store, file, mode, sentMode] of [
    ["android", "google-play-release.yml", "sign", "sign"],
    ["ios", "apple-vault-access.yml", "upload", "testflight"],
    ["macos", "apple-store-release.yml", "build", "build"],
    ["windows", "windows-store-package.yml", "build", undefined],
  ]) {
    const result = await storeRelease({
      store, mode, request_id: id, release_channel: "production", capabilities: { push_notifications: true },
    }, async (path, body) => {
      assert.ok(path.includes("/workflows/" + file + "/"));
      if (body === undefined) return listing([]);
      assert.equal(body.ref, "prod");
      assert.equal(body.inputs.app, "internal");
      assert.equal(body.inputs.release_channel, store === "ios" ? undefined : "preview");
      assert.equal(body.inputs.mode, sentMode);
      assert.deepEqual(JSON.parse(body.inputs.capabilities), {
        version: 1, app: "internal", channel: "preview", push_notifications: false, associated_domains: true,
      });
      assert.doesNotMatch(JSON.stringify(body), /never forward|production/);
      return {statusCode: 200, payload: {workflow_run_id: 150}};
    }, config);
    assert.equal(result.runs[0].mode, mode);
  }
});

test("invalid Preview capabilities fail before dispatch", async () => {
  await assert.rejects(storeRelease({ mode: "sign", request_id: id }, async (_path, body) => {
    assert.equal(body, undefined);
    return listing([]);
  }, { nativeStore: { capabilities: { preview: { push_notifications: "false" } } } }), /supported boolean/);
});

test("cannot dispatch a Windows or Mac upload through the Preview store operation", async () => {
  for (const store of ["windows", "macos", "untrusted.yml"]) {
    await assert.rejects(storeRelease({ store, mode: "upload", request_id: id }, async () => {
      assert.fail("unsupported workflows must not reach GitHub");
    }), /Unsupported/);
  }
});
