const repository = "dotcomrow/cloudflare-shell-template-app";
const workflows = {
  android: { file: "google-play-release.yml", prefix: "Play internal/preview ", modes: { build: "build", sign: "sign", upload: "upload" }, inputs: { release_channel: "preview" } },
  ios: { file: "apple-vault-access.yml", prefix: "Apple ios internal/preview ", modes: { build: "build", sign: "sign", upload: "testflight" }, inputs: {} },
  macos: { file: "apple-store-release.yml", prefix: "Apple macos internal/preview ", modes: { build: "build" }, inputs: { release_channel: "preview", platform: "macos" } },
  windows: { file: "windows-store-package.yml", prefix: "Windows internal/preview ", modes: { build: "build" }, inputs: { release_channel: "preview" } },
} as const;
type Store = keyof typeof workflows;
const requestIdPattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

export function storeGitHubHeaders(token: string): Record<string, string> {
  return {
    authorization: `Bearer ${token}`,
    accept: "application/vnd.github+json",
    "user-agent": "Suncoast-Platform-Deploy/1.0",
    "x-github-api-version": "2026-03-10",
  };
}

type GitHubResponse = { statusCode: number; payload: unknown };
type GitHubRequest = (path: string, body?: unknown) => Promise<GitHubResponse>;
type StoreRun = { id: number; mode: string; status: string; conclusion: string | null; url: string; created_at?: string };

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function rejected(status: number, message: string): Error {
  return Object.assign(new Error(message), { status });
}

export function resolveStoreGitHubApp(
  dedicated: Record<string, unknown>[], existing: Record<string, unknown>,
): { appId: string; installationId: string; privateKey: string } {
  const read = (value: unknown): string => typeof value === "string" ? value.trim() : "";
  const hasDedicated = dedicated.some((entry) => Object.keys(entry).length);
  const [appId, installationId, privateKey] = hasDedicated
    ? dedicated.map((entry) => read(entry.value))
    : [
      read(existing.app_id) || read(existing.github_app_id) || read(existing["github-app-id"]),
      read(existing.installation_id) || read(existing.github_app_installation_id) || read(existing["github-app-installation-id"]),
      read(existing.private_key) || read(existing.github_app_private_key) || read(existing["github-app-private-key"]),
    ];
  if (!/^\d+$/.test(appId) || !/^\d+$/.test(installationId) || !privateKey) {
    throw rejected(503, "Store workflow GitHub App access is not configured.");
  }
  return { appId, installationId, privateKey };
}

export function isInternalPreviewStoreApp(app: { app_key: string; keycloak_realm: string; preview_hostname?: string | null }): boolean {
  return app.keycloak_realm === "internal"
    && app.app_key === "internal"
    && app.preview_hostname === "internal-preview.suncoast.systems";
}

const capabilityFields = ["push_notifications", "associated_domains"] as const;

function previewStoreCapabilities(config: unknown): string | undefined {
  const stores = record(record(config).nativeStore);
  const policy = record(stores.capabilities).preview;
  if (policy === undefined || policy === null) return undefined;
  const values = record(policy);
  if (typeof policy !== "object" || Array.isArray(policy)
      || Object.keys(values).some((key) => !capabilityFields.some((field) => field === key) || typeof values[key] !== "boolean")) {
    throw rejected(400, "Preview store capabilities must be saved as supported boolean settings in Apps.");
  }
  if (Object.keys(values).length === 0) return undefined;
  return JSON.stringify({ version: 1, app: "internal", channel: "preview", ...values });
}

export async function storeRelease(input: unknown, github: GitHubRequest, appConfig?: unknown) {
  const { mode, request_id, store = "android" } = record(input);
  if (typeof store !== "string" || !Object.hasOwn(workflows, store)) {
    throw rejected(400, "Unsupported Preview store.");
  }
  const workflow = workflows[store as Store];
  const modes: Readonly<Record<string, string>> = workflow.modes;
  if (typeof mode !== "string" || (mode !== "list" && !Object.hasOwn(modes, mode))) {
    throw rejected(400, "Unsupported store release action.");
  }
  if (mode !== "list" && (typeof request_id !== "string" || !requestIdPattern.test(request_id))) {
    throw rejected(400, "A store operation request ID is required.");
  }

  const path = `/repos/${repository}/actions/workflows/${workflow.file}`;
  const response = await github(`${path}/runs?branch=prod&event=workflow_dispatch&per_page=50`);
  if (response.statusCode !== 200) throw rejected(502, "GitHub could not read store builds.");
  const workflowRuns = record(response.payload).workflow_runs;
  if (!Array.isArray(workflowRuns)) throw rejected(502, "GitHub returned an invalid workflow run list.");
  const runs = workflowRuns.flatMap((input): StoreRun[] => {
    const item = record(input);
    if (typeof item.id !== "number" || !Number.isSafeInteger(item.id) || item.id < 1
        || typeof item.display_title !== "string" || !item.display_title.startsWith(workflow.prefix)
        || typeof item.status !== "string") return [];
    const [workflowMode] = item.display_title.slice(workflow.prefix.length).split(" ");
    const action = Object.keys(modes).find((key) => modes[key] === workflowMode);
    if (!action) return [];
    return [{
      id: item.id, mode: action, status: item.status,
      conclusion: typeof item.conclusion === "string" ? item.conclusion : null,
      url: `https://github.com/${repository}/actions/runs/${item.id}`,
      ...(typeof item.created_at === "string" ? { created_at: item.created_at } : {}),
    }];
  });
  if (mode === "list") return { runs: runs.slice(0, 10) };
  const workflowMode = modes[mode];
  const duplicate = workflowRuns.find((item) => record(item).display_title === `${workflow.prefix}${workflowMode} ${request_id}`);
  if (duplicate) return { runs: runs.filter((run) => run.id === record(duplicate).id) };
  if (runs.some((run) => run.status !== "completed")) {
    throw rejected(409, "A store build is already active. Refresh store releases to track it.");
  }
  const capabilities = previewStoreCapabilities(appConfig);
  const dispatch = await github(`${path}/dispatches`, {
    ref: "prod",
    inputs: {
      app: "internal", ...workflow.inputs, request_id,
      ...(store === "windows" ? {} : { mode: workflowMode }),
      ...(capabilities ? { capabilities } : {}),
    },
  });
  if (dispatch.statusCode !== 200) {
    throw rejected(502, "GitHub did not confirm the store build. Refresh store releases before trying again.");
  }
  const id = record(dispatch.payload).workflow_run_id;
  if (typeof id !== "number" || !Number.isSafeInteger(id) || id < 1) {
    throw rejected(502, "GitHub did not return a build number. Refresh store releases before trying again.");
  }
  return { runs: [{ id, mode, status: "queued", conclusion: null,
    url: `https://github.com/${repository}/actions/runs/${id}` }, ...runs.slice(0, 9)] };
}
