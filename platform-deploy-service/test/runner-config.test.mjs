import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";

const manifestPath = fileURLToPath(
  new URL("../../manifests/75-platform-deploy-service.yaml", import.meta.url),
);
const manifest = readFileSync(manifestPath, "utf8");

function runnerScript() {
  const marker = "  run.sh: |\n";
  const start = manifest.indexOf(marker);
  assert.notEqual(start, -1, "platform deploy runner ConfigMap is missing run.sh");
  const bodyStart = start + marker.length;
  const end = manifest.indexOf("\n---\n", bodyStart);
  assert.notEqual(end, -1, "platform deploy runner ConfigMap is not document-terminated");
  return manifest.slice(bodyStart, end).replace(/^    /gm, "");
}

test("shell release metadata is generated before the worker build", () => {
  const script = runnerScript();
  const buildFunction = script.slice(script.indexOf("build_app_artifacts()"));
  const prepareCall = buildFunction.indexOf("\n  prepare_shell_release_metadata\n");
  const workerBuild = buildFunction.indexOf("npm run cf:build");

  assert.notEqual(prepareCall, -1);
  assert.notEqual(workerBuild, -1);
  assert.ok(prepareCall < workerBuild);
  assert.match(script, /metadata_script="scripts\/generate-release-metadata\.mjs"/);
  assert.match(script, /node "\$\{metadata_script\}" context/);
  assert.match(script, /node "\$\{metadata_script\}" build/);
  assert.match(script, /release-metadata\.json/);
  assert.match(script, /fetch --force --tags --unshallow origin/);
});

test("embedded deployment runner has valid POSIX shell syntax", () => {
  const result = spawnSync("sh", ["-n"], {
    input: runnerScript(),
    encoding: "utf8",
  });
  assert.equal(result.status, 0, result.stderr);
});

test("successful updates publish an idempotent shell-build release", () => {
  const script = runnerScript();
  const terraformSuccess = script.indexOf(
    'tfe_poll_run "${production_run_id}" "${PRODUCTION_WORKSPACE}"',
  );
  const publishCall = script.indexOf("\n    publish_shell_build_release\n");

  assert.notEqual(terraformSuccess, -1);
  assert.notEqual(publishCall, -1);
  assert.ok(terraformSuccess < publishCall);
  assert.match(script, /shell_release_tag="shell-build-\$\{SHELL_RELEASE_VERSION\}"/);
  assert.match(script, /releases\/tags\/\$\{encoded_tag\}/);
  assert.match(script, /releases\/assets\/\$\{existing_asset_id\}/);
  assert.match(script, /--data-binary "@\$\{SHELL_RELEASE_METADATA\}"/);
});

test("initial application releases remain limited to create operations", () => {
  const script = runnerScript();
  assert.match(
    script,
    /create_github_release\(\) \{\n  \[ "\$\{OPERATION_TYPE:-redeploy\}" = "create" \] \|\| return 0/,
  );
});
