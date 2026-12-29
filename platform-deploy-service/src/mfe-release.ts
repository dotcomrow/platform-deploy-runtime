import {
  type GitHubClient, type WorkflowRun, dispatchWorkflow, record, releaseError,
  runsForWorkflow, validRunId,
} from "./release-workflows.js";

type Channel = "preview" | "prod";
type ReleaseSource = {
  repository: string;
  registryTargetInput: boolean;
};
type RegistryRelease = { module_version: string; manifest_url: string; sha: string; channel: Channel };
type ReleaseCheck = { run: WorkflowRun; version: string; preview: RegistryRelease | null; production: RegistryRelease | null };
type ReleaseDependencies = {
  github: GitHubClient;
  readRegistry: (module: string, version: string, channel: Channel) => Promise<unknown | null>;
  activate: (releases: RegistryRelease[]) => Promise<Record<string, unknown>>;
};

const modulePattern = /^[a-z0-9][a-z0-9._-]{0,127}$/;
const publishWorkflow = "publish.yml";

export function readMfeSource(module: unknown, sources: unknown): ReleaseSource | null {
  if (typeof module !== "string" || !modulePattern.test(module)) return null;
  const source = record(record(sources)[module]);
  if (typeof source.repository !== "string" || !/^dotcomrow\/[a-z0-9][a-z0-9_-]{0,99}$/.test(source.repository)) return null;
  return {
    repository: source.repository,
    registryTargetInput: source.registry_target_input === true,
  };
}

function readRelease(
  raw: unknown, module: string, version: string, sha: string, channel: Channel, registry: URL,
): RegistryRelease | null {
  if (raw === null) return null;
  const value = record(raw);
  const manifest = typeof value.manifest_url === "string" ? URL.parse(value.manifest_url) : null;
  if (value.module_key !== module || value.module_version !== version || value.channel !== channel
      || record(value.release).sha !== sha || !manifest || manifest.origin !== registry.origin
      || manifest.username || manifest.password || !manifest.pathname.startsWith("/assets/")) {
    throw releaseError(409, "The published registry version does not match this GitHub run.");
  }
  return { module_version: version, manifest_url: manifest.href, sha, channel };
}

async function checkRun(
  module: string, run: WorkflowRun | undefined, registry: URL, read: ReleaseDependencies["readRegistry"],
): Promise<ReleaseCheck | null> {
  if (!run?.sha || run.status !== "completed" || run.conclusion !== "success") return null;
  const sha = run.sha;
  const version = `sha-${sha.slice(0, 12)}`;
  const [preview, production] = await Promise.all((["preview", "prod"] as const).map(async channel =>
    readRelease(await read(module, version, channel), module, version, sha, channel, registry)
  ));
  return { run, version, preview, production };
}

export async function mfeRelease(
  input: unknown, source: ReleaseSource, registry: URL, dependencies: ReleaseDependencies,
) {
  const { module_key: module, mode, run_id: runId, destination } = record(input);
  if (typeof module !== "string" || !modulePattern.test(module) ||
      !["list", "publish", "rollout"].includes(String(mode))) {
    throw releaseError(400, "Invalid managed MFE release request.");
  }
  if (mode === "rollout" && (!validRunId(runId) || (destination !== "preview" && destination !== "both"))) {
    throw releaseError(400, "Select the GitHub run and the sites to update.");
  }
  const runs = await runsForWorkflow(dependencies.github, source.repository, publishWorkflow);
  const newest = runs.reduce<WorkflowRun | undefined>(
    (latest, run) => !latest || run.id > latest.id ? run : latest, undefined,
  );
  if (mode === "publish") {
    if (runs.some(run => run.status !== "completed")) {
      throw releaseError(409, "A Publish workflow is already running for this MFE.");
    }
    const started = await dispatchWorkflow(dependencies.github, source.repository, publishWorkflow, {
      build_mode: "production",
      ...(source.registryTargetInput ? { registry_target: "production" } : {}),
    });
    return { run: started };
  }
  const checked = await checkRun(module, newest, registry, dependencies.readRegistry);
  if (mode === "list") return {
    run: newest ?? null,
    release: checked && {
      version: checked.version, preview_published: checked.preview !== null, production_published: checked.production !== null,
    },
  };
  if (!checked || checked.run.id !== runId || !checked.preview) {
    throw releaseError(409, "Rollout requires the newest successful Publish run and its verified Preview registry version.");
  }
  const releases = [checked.preview];
  if (destination === "both") {
    if (!checked.production) throw releaseError(409, "Promote this release in the production registry first.");
    releases.push(checked.production);
  }
  return {
    module_version: checked.version,
    ...await dependencies.activate(releases),
  };
}

export type CmsReleaseRow = {
  id: string;
  status: string;
  release_channel: string;
  module_key: string;
  props_json: unknown;
};

export async function readCmsReleaseRows(
  readPage: (offset: number, limit: number) => Promise<unknown>,
): Promise<CmsReleaseRow[]> {
  const rows: CmsReleaseRow[] = [];
  const limit = 100;
  while (true) {
    // Directus supports offsets for UUID-sorted results, while range filters on UUIDs are unavailable.
    const page = await readPage(rows.length, limit);
    if (!Array.isArray(page)) {
      throw releaseError(502, "Could not read the CMS bindings.");
    }
    if (!page.length) return rows;
    const first = page[0]?.id;
    if (typeof first !== "string" || (rows.length && first <= rows.at(-1)!.id)) {
      throw releaseError(502, "Could not paginate the CMS bindings.");
    }
    rows.push(...page);
  }
}

export function planCmsRelease(
  module: string, release: RegistryRelease, registry: URL, blocks: CmsReleaseRow[],
) {
  return blocks.flatMap(block => {
    if (block.status === "archived" ||
        block.release_channel !== release.channel || block.module_key !== "mfe-generic-remote") return [];
    const props = record(block.props_json);
    const registryKey = props.registryKey ?? props.registry_key ?? props.moduleKey ?? props.module_key;
    if (registryKey !== module) return [];
    const next = {
      ...props, version: release.module_version, manifestUrl: release.manifest_url,
      registryUrl: registry.origin, channel: release.channel,
    };
    return [{
      id: block.id,
      changed: next.version !== props.version || next.manifestUrl !== props.manifestUrl
        || next.registryUrl !== props.registryUrl || next.channel !== props.channel,
      props_json: next,
    }];
  });
}
