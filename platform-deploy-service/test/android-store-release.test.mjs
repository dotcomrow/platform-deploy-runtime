import assert from "node:assert/strict";
import test from "node:test";
import { androidStoreRelease, isInternalPreviewStoreApp, resolveStoreGitHubApp, storeGitHubHeaders } from "../src/android-store-release.ts";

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
  const result = await androidStoreRelease({ mode: "sign", request_id: id, ref: "other", release_channel: "production" },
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
  assert.equal((await androidStoreRelease({ mode: "upload", request_id: id }, mock)).runs[0].id, 151);
  await assert.rejects(androidStoreRelease({ mode: "sign", request_id: id }, mock), /already active/);
});

test("only lists preview runs with canonical GitHub run links", async () => {
  const result = await androidStoreRelease({mode: "list"}, async () => listing([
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
