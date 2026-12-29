export const SHELL_REPOSITORY = "dotcomrow/cloudflare-shell-template-app";
export const RELEASE_REF = "prod";

export type GitHubClient = (path: string, body?: unknown) => Promise<{ statusCode: number; payload: unknown }>;

export type WorkflowRun = {
  id: number;
  status: string;
  conclusion: string | null;
  title: string;
  sha: string | null;
  created_at?: string;
  url: string;
};

export function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

export function releaseError(status: number, message: string): Error {
  return Object.assign(new Error(message), { status });
}

export function validRunId(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

export function validOperationId(value: unknown): value is string {
  return typeof value === "string" && /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(value);
}

function runUrl(repository: string, id: number): string {
  return `https://github.com/${repository}/actions/runs/${id}`;
}

export function workflowPath(repository: string, workflow: string): string {
  return `/repos/${repository}/actions/workflows/${workflow}`;
}

const prodDispatch = (item: Record<string, unknown>) =>
  item.head_branch === RELEASE_REF && item.event === "workflow_dispatch";

export async function runsForWorkflow(
  github: GitHubClient, repository: string, workflow: string,
): Promise<WorkflowRun[]> {
  const path = workflowPath(repository, workflow);
  const result = await github(`${path}/runs?branch=${RELEASE_REF}&event=workflow_dispatch&per_page=50`);
  const values = record(result.payload).workflow_runs;
  if (result.statusCode !== 200 || !Array.isArray(values)) {
    throw releaseError(502, "GitHub could not read the release workflow history.");
  }
  return values.flatMap(value => {
    const row = record(value);
    if (!validRunId(row.id) || typeof row.status !== "string" || !prodDispatch(row)
      || typeof row.display_title !== "string") return [];
    return [{
      id: row.id, status: row.status,
      conclusion: typeof row.conclusion === "string" ? row.conclusion : null,
      title: row.display_title,
      sha: typeof row.head_sha === "string" && /^[a-f0-9]{40}$/.test(row.head_sha) ? row.head_sha : null,
      url: runUrl(repository, row.id),
      ...(typeof row.created_at === "string" ? { created_at: row.created_at } : {}),
    }];
  });
}

export async function dispatchWorkflow(
  github: GitHubClient, repository: string, workflow: string, inputs: Record<string, string | boolean>,
): Promise<WorkflowRun> {
  const response = await github(`${workflowPath(repository, workflow)}/dispatches`, {
    ref: RELEASE_REF, inputs,
  });
  const id = record(response.payload).workflow_run_id;
  if (response.statusCode !== 200 || !validRunId(id)) {
    throw releaseError(502, "GitHub did not confirm the run. Refresh workflow history before retrying.");
  }
  return { id, title: "", status: "queued", conclusion: null, sha: null, url: runUrl(repository, id) };
}
