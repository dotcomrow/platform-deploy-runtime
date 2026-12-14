export type OperationType = "create" | "update" | "redeploy" | "delete" | "destroy";
export type DeploymentStrategy = "terraform_cloud" | "local_terraform";

export function operationSequence(operationType: OperationType, strategy?: DeploymentStrategy): "create" | "recreate" | "destroy" {
  if (operationType === "delete" || operationType === "destroy") {
    return "destroy";
  }
  // NiFi's create sequence applies to existing workspaces without destroy steps.
  if (operationType === "redeploy" || (operationType === "update" && strategy !== "terraform_cloud")) {
    return "recreate";
  }
  return "create";
}
