import assert from "node:assert/strict";
import test from "node:test";
import { operationSequence } from "../src/deployment-sequence.ts";

test("Terraform Cloud updates use the existing workspaces without destroy steps", () => {
  assert.equal(operationSequence("update", "terraform_cloud"), "create");
  assert.equal(operationSequence("create", "terraform_cloud"), "create");
  assert.equal(operationSequence("redeploy", "terraform_cloud"), "recreate");
  assert.equal(operationSequence("destroy", "terraform_cloud"), "destroy");
  assert.equal(operationSequence("delete", "terraform_cloud"), "destroy");
  assert.equal(operationSequence("update", "local_terraform"), "recreate");
});
