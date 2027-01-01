import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

test("a canceled rollout cannot replace the status of a newer rollout", { timeout: 10000 }, async (t) => {
  const app = { id: "app", deployment_status: "deploying", last_error: null };
  const operations = new Map([
    ["canceled", {
      id: "canceled", app_id: app.id, operation_type: "update", status: "canceled",
      date_created: "2027-01-01T00:00:00Z",
    }],
    ["replacement", {
      id: "replacement", app_id: app.id, operation_type: "update", status: "running",
      date_created: "2027-01-01T00:01:00Z",
    }],
  ]);
  const steps = new Map();
  const directus = createServer(async (req, res) => {
    const url = new URL(req.url, "http://localhost");
    const [, , collection, id] = url.pathname.split("/");
    const { searchParams } = url;
    let data;
    if (req.method === "GET" && collection === "platform_app_operations") {
      const operationId = searchParams.get("filter[id][_eq]");
      if (id || operationId) {
        const operation = operations.get(id || operationId);
        data = id ? operation : [operation];
      } else {
        data = [...operations.values()]
          .filter((operation) => operation.app_id === searchParams.get("filter[app_id][_eq]"))
          .sort((first, second) => second.date_created.localeCompare(first.date_created))
          .slice(0, Number(searchParams.get("limit")));
      }
    } else if (req.method === "GET" && collection === "platform_app_operation_steps") {
      data = [...steps.values()].filter((step) =>
        step.operation_id === searchParams.get("filter[operation_id][_eq]") &&
        step.step_key === searchParams.get("filter[step_key][_eq]"));
    } else if (req.method === "POST" || req.method === "PATCH") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const patch = JSON.parse(Buffer.concat(chunks).toString());
      if (collection === "platform_app_operation_steps") {
        data = { ...steps.get(id), ...patch };
        steps.set(id || data.id, data);
      } else if (collection === "platform_app_operations") {
        data = Object.assign(operations.get(id), patch);
      } else if (collection === "platform_apps" && id === app.id) {
        data = Object.assign(app, patch);
      }
    }
    res.writeHead(data === undefined ? 404 : 200, { "content-type": "application/json" });
    res.end(JSON.stringify({ data }));
  });
  directus.listen(0, "127.0.0.1");
  await once(directus, "listening");
  t.after(() => { directus.close(); directus.closeAllConnections(); });

  const portReservation = createServer();
  portReservation.listen(0, "127.0.0.1");
  await once(portReservation, "listening");
  const port = portReservation.address().port;
  await new Promise((resolve) => portReservation.close(resolve));
  const service = spawn(process.execPath, [fileURLToPath(new URL("../dist/server.js", import.meta.url))], {
    env: {
      ...process.env,
      PORT: String(port),
      DIRECTUS_BASE_URL: `http://127.0.0.1:${directus.address().port}`,
      DIRECTUS_STATIC_TOKEN: "fixture",
      INTERNAL_TOKEN: "fixture",
      PLATFORM_DEPLOY_NOTIFICATIONS_ENABLED: "false",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  t.after(() => service.kill());
  await once(service.stdout, "data");

  const finish = async (operation, body) => {
    const response = await fetch(`http://127.0.0.1:${port}/internal/operations/${operation}/finish`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: "Bearer fixture" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(2000),
    });
    const payload = await response.json();
    assert.equal(response.status, 200, JSON.stringify(payload));
    return payload;
  };

  const lateFailure = { status: "failed", error_message: "Canceled rollout reported a late failure." };
  assert.equal((await finish("canceled", lateFailure)).status, "canceled");
  assert.equal(app.deployment_status, "deploying");
  assert.equal(app.last_error, null);
  assert.equal(operations.get("canceled").status, "canceled");
  assert.equal([...steps.values()].find((step) =>
    step.operation_id === "canceled" && step.step_key === "finish").status, "canceled");

  assert.equal((await finish("replacement", { status: "succeeded" })).status, "succeeded");
  assert.equal(operations.get("replacement").status, "succeeded");
  assert.equal((await finish("canceled", lateFailure)).status, "canceled");
  assert.equal(app.deployment_status, "deployed");
  assert.equal(app.last_error, null);

  operations.set("latest", {
    id: "latest", app_id: app.id, operation_type: "update", status: "running",
    date_created: "2027-01-01T00:02:00Z",
  });
  const actualFailure = { status: "failed", error_message: "Latest rollout failed." };
  assert.equal((await finish("latest", actualFailure)).status, "failed");
  assert.equal(app.deployment_status, "failed");
  assert.equal(app.last_error, actualFailure.error_message);
});
