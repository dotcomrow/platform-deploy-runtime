import {
  SHELL_REPOSITORY, RELEASE_REF, type GitHubClient, type WorkflowRun,
  dispatchWorkflow, record, releaseError, runsForWorkflow, validOperationId,
} from "./release-workflows.js";

const stores = ["ios", "android", "macos", "windows"] as const;
type Store = typeof stores[number];
type Channel = "preview" | "production";
type Mode = "build" | "sign" | "upload" | "testflight" | "publish-production";
type Target = { workflow: string; title: string; inputs: Record<string, string | boolean>; mode: Mode };
type App = {
  app_key: string;
  preview_hostname?: string | null;
  production_hostname?: string | null;
  keycloak_realm: string;
  config_json?: unknown;
};
type ProfileReader = (path: string) => Promise<unknown | null>;

export function nativeReleaseChannel(value: unknown): Channel {
  if (value !== "preview" && value !== "production") {
    throw releaseError(400, "Select Preview or Production.");
  }
  return value;
}

async function readProfile(app: App, channel: Channel, read: ProfileReader, sources: unknown) {
  if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(app.app_key)) {
    throw releaseError(400, "Invalid managed app key.");
  }
  const repository = record(sources)[`${app.keycloak_realm}/${app.app_key}`];
  const path = repository
    ? `${repository}/${RELEASE_REF}/native/apps/${app.app_key}/store/${channel}.json`
    : `${SHELL_REPOSITORY}/${RELEASE_REF}/native/store/profiles/${app.app_key}/${channel}.json`;
  if (repository !== undefined &&
      (typeof repository !== "string" || !/^dotcomrow\/[a-z0-9][a-z0-9_-]{0,99}$/.test(repository))) {
    throw releaseError(503, "The native source repository is not configured correctly.");
  }
  const profile = record(await read(path));
  return profile.app === app.app_key && profile.release_channel === channel ? profile : {};
}

function plan(app: App, channel: Channel, store: Store, profile: Record<string, unknown>): Target[] {
  const inputs: Record<string, string> = { app: app.app_key, release_channel: channel };
  const label = `${app.app_key}/${channel}`;
  if (store === "android") {
    const targets: Target[] = (["build", "sign", "upload"] as const).map(mode => ({
      mode, workflow: "google-play-release.yml", title: `Play ${label} ${mode}`, inputs: { ...inputs, mode },
    }));
    if (channel === "production" && record(profile.android).production_publish_track === "production") {
      targets.push({
        mode: "publish-production", workflow: "google-play-release.yml", title: `Play ${label} upload-production`,
        inputs: { ...inputs, mode: "upload", publish_production: true },
      });
    }
    return targets;
  }
  if (store === "windows") {
    return [{ mode: "build", workflow: "windows-store-package.yml", title: `Windows ${label} build`, inputs }];
  }
  const hasDirectusHost = usesDirectusHost(profile, store);
  if (hasDirectusHost) {
    inputs.app_context = JSON.stringify({ version: 1, app: app.app_key, channel, host: registeredHostname(app, channel) });
  }
  const shared = (mode: Mode, workflowMode: string = mode): Target => ({
    mode, workflow: "apple-store-release.yml", title: `Apple ${store} ${label} ${workflowMode}`,
    inputs: { ...inputs, platform: store, mode: workflowMode },
  });
  if (store !== "ios") return [shared("build"), shared("upload")];
  if (hasDirectusHost || app.keycloak_realm !== "internal" || app.app_key !== "internal") {
    return [
      shared("build"),
      ...(channel === "preview"
        ? [shared("upload", "upload-testflight")]
        : [shared("upload"), shared("testflight", "upload-testflight")]),
    ];
  }
  const workflow = channel === "preview" ? "apple-vault-access.yml" : "apple-production-vault-access.yml";
  const internal = (mode: Mode, workflowMode: string): Target => ({
    mode, workflow, title: `Apple ios ${label} ${workflowMode}`, inputs: { app: app.app_key, mode: workflowMode },
  });
  return [
    channel === "preview" ? internal("build", "build") : shared("build"),
    internal("sign", "sign"),
    ...(channel === "preview" ? [internal("upload", "testflight")] : [internal("upload", "app-store"), internal("testflight", "testflight")]),
  ];
}

function capabilities(app: App, channel: Channel): string | undefined {
  const policy = record(record(record(app.config_json).nativeStore).capabilities)[channel];
  if (policy === undefined || policy === null) return undefined;
  const values = record(policy);
  if (typeof policy !== "object" || Array.isArray(policy) ||
      Object.entries(values).some(([key, value]) =>
        !["push_notifications", "associated_domains"].includes(key) || typeof value !== "boolean")) {
    throw releaseError(400, "Save valid store capabilities in Apps before starting the workflow.");
  }
  if (!Object.keys(values).length) return undefined;
  return JSON.stringify({ version: 1, app: app.app_key, channel, ...values });
}

function registeredHostname(app: App, channel: Channel): string | undefined {
  const host = channel === "preview" ? app.preview_hostname : app.production_hostname;
  if (typeof host !== "string" || host.length > 253 || host.trim() !== host) return undefined;
  const labels = host.split(".");
  return labels.length >= 2 && labels.every(label => label.length <= 63 && /^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(label))
    ? host : undefined;
}

function usesDirectusHost(profile: Record<string, unknown>, store: Store): boolean {
  return store === "ios" && record(profile.ios).app_host_source === "directus";
}

function targetInProfile(profile: Record<string, unknown>, app: App, channel: Channel, store: Store): boolean {
  if (!Object.keys(record(profile[store])).length) return false;
  const registeredHost = registeredHostname(app, channel);
  if (!registeredHost) return false;
  if (usesDirectusHost(profile, store)) return true;
  const host = record(profile[store]).app_host ?? record(profile.flutter).app_host;
  return host === registeredHost;
}

type NativeRun = WorkflowRun & { mode: Mode };

async function history(github: GitHubClient, targets: Target[]): Promise<NativeRun[]> {
  const workflows = new Set(targets.map(target => target.workflow));
  return (await Promise.all(Array.from(workflows, async workflow =>
    (await runsForWorkflow(github, SHELL_REPOSITORY, workflow)).flatMap(run => {
      const match = targets.find(target => target.workflow === workflow &&
        (run.title === target.title || run.title.startsWith(`${target.title} `)));
      return match ? [{ ...run, mode: match.mode }] : [];
    })))).flat().sort((a, b) => b.id - a.id);
}

async function start(github: GitHubClient, target: Target, runs: NativeRun[], requestId: string, snapshot?: string) {
  const duplicate = runs.find(run => run.title === `${target.title} ${requestId}`);
  if (duplicate) return duplicate;
  if (runs.some(run => run.status !== "completed")) {
    throw releaseError(409, "A release for this app, store, and environment is already active.");
  }
  const launched = await dispatchWorkflow(github, SHELL_REPOSITORY, target.workflow, {
    ...target.inputs, request_id: requestId,
    ...(snapshot ? { capabilities: snapshot } : {}),
  });
  return { ...launched, mode: target.mode };
}

export async function nativeRelease(input: unknown, app: App, read: ProfileReader, github: GitHubClient, sources: unknown) {
  const { mode, store: requested, channel: channelValue, request_id: requestId } = record(input);
  const channel = nativeReleaseChannel(channelValue);
  const profile = await readProfile(app, channel, read, sources);
  const available = stores.filter(store => targetInProfile(profile, app, channel, store));
  const options = available.map(store => ({
    store, modes: plan(app, channel, store, profile).map(target => target.mode),
    ...(store === "android" ? { track: record(profile.android).track } : {}),
    ...(store === "windows" ? { artifact: record(profile.windows).client === "flutter" ? "Windows ZIP" : "Microsoft Store package" } : {}),
  }));
  if (mode !== "list" && !validOperationId(requestId)) {
    throw releaseError(400, "Invalid native release request ID.");
  }
  const snapshot = mode === "list" ? undefined : capabilities(app, channel);
  if (mode === "batch" || mode === "production-batch") {
    if (requested !== undefined || (mode === "production-batch" && channel !== "production")) {
      throw releaseError(400, "Select the proper environment for this release.");
    }
    const batch = await Promise.all(available
      .filter(store => store !== "macos" || mode === "production-batch")
      .map(async store => {
        const targets = plan(app, channel, store, profile);
        const has = (mode: Mode) => targets.some(entry => entry.mode === mode);
        const targetMode = store === "windows" ? "build" :
          store === "android" && mode === "batch" ? "sign" :
          store === "android" && has("publish-production") ? "publish-production" :
          store === "ios" && mode === "batch" && has("testflight") ? "testflight" : "upload";
        const target = targets.find(entry => entry.mode === targetMode);
        if (!target) return { store, mode: targetMode, error: "No reviewed workflow is configured." };
        try {
          const runs = await history(github, targets);
          return { store, mode: targetMode, run: await start(github, target, runs, requestId as string, snapshot) };
        } catch (error) {
          const message = error instanceof Error && error.message
            ? error.message : "GitHub did not confirm dispatch. Check the workflow history before retrying.";
          return { store, mode: targetMode, error: message };
        }
      }));
    if (!batch.length) throw releaseError(400, "This app has no configured release targets for the selected environment.");
    return { options, store: null, runs: [], batch };
  }
  const selected = available.find(store => store === requested) ?? (mode === "list" ? available[0] : undefined);
  if (!selected) {
    if (mode === "list") return { options, store: null, runs: [] };
    throw releaseError(400, "This app has no reviewed profile for the selected store and environment.");
  }
  const targets = plan(app, channel, selected, profile);
  const target = targets.find(entry => entry.mode === mode);
  if (mode !== "list" && !target) throw releaseError(400, "Invalid native release action.");
  const runs = await history(github, targets);
  if (!target) return { options, store: selected, runs: runs.slice(0, 10) };
  const launched = await start(github, target, runs, requestId as string, snapshot);
  return { options, store: selected, runs: [launched, ...runs.filter(run => run.id !== launched.id).slice(0, 9)] };
}
