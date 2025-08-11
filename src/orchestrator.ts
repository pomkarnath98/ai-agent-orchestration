import { query } from "./db";
import { enqueueNodeTaskPayload } from "./queue";
import { findAgentFor, markAgentFailure } from "./utils";
import { EventEmitter } from "events";
import { pushEventToReplay } from "./cache";

export const orchestratorEvents = new EventEmitter();

export async function submitTask(
  workflowId: string | null,
  inlineDag: any,
  input: any
) {
  let dag = inlineDag;
  if (!dag) {
    const res = await query("SELECT dag FROM workflows WHERE id=$1", [
      workflowId,
    ]);
    if (res.rowCount === 0) throw new Error("workflow not found");
    dag = res.rows[0].dag;
  }

  const r = await query(
    "INSERT INTO tasks(workflow_id, input, state, progress) VALUES($1,$2,$3,$4) RETURNING id",
    [workflowId, input, "pending", JSON.stringify({})]
  );
  const taskId = r.rows[0].id;

  const entries = Array.isArray(dag.entry) ? dag.entry : [dag.entry];
  for (const entry of entries) {
    await enqueueNode(taskId, entry, { input }, dag);
  }

  orchestratorEvents.emit("task:created", { taskId });
  await pushEventToReplay(taskId, {
    event: "task:created",
    taskId,
    ts: new Date().toISOString(),
  });
  return taskId;
}

export async function enqueueNode(
  taskId: string,
  nodeId: string,
  payload: any,
  dag: any
) {
  const nodeDef = dag.nodes?.[nodeId] || {};
  const nodeFilter = { type: nodeDef.type, resources: nodeDef.resources || {} };
  const agent = await findAgentFor(nodeFilter);

  if (!agent) {
    await query("UPDATE tasks SET state=$1, updated_at=now() WHERE id=$2", [
      "failed",
      taskId,
    ]);
    orchestratorEvents.emit("task:failed", {
      taskId,
      reason: "no-agent-available",
      nodeId,
    });
    await pushEventToReplay(taskId, {
      event: "task:failed",
      taskId,
      reason: "no-agent-available",
      nodeId,
      ts: new Date().toISOString(),
    });
    throw new Error("No agent available for node " + nodeId);
  }

  await enqueueNodeTaskPayload(taskId, nodeId, payload, agent.id);
  const t = await query("SELECT progress FROM tasks WHERE id=$1", [taskId]);
  const progress = t.rows[0].progress || {};
  progress[nodeId] = {
    status: "queued",
    agent: agent.id,
    queuedAt: new Date().toISOString(),
  };
  await query(
    "UPDATE tasks SET progress=$1, state=$2, updated_at=now() WHERE id=$3",
    [progress, "running", taskId]
  );

  orchestratorEvents.emit("node:queued", { taskId, nodeId, agentId: agent.id });
  await pushEventToReplay(taskId, {
    event: "node:queued",
    taskId,
    nodeId,
    agentId: agent.id,
    ts: new Date().toISOString(),
  });
  return true;
}

export async function handleNodeComplete(
  taskId: string,
  nodeId: string,
  output: any
) {
  await query(
    "INSERT INTO task_results(task_id, node_id, payload) VALUES($1,$2,$3)",
    [taskId, nodeId, output]
  );

  const t = await query("SELECT progress, workflow_id FROM tasks WHERE id=$1", [
    taskId,
  ]);
  const progress = t.rows[0]?.progress || {};
  progress[nodeId] = {
    status: "completed",
    completedAt: new Date().toISOString(),
    resultId: output.id || null,
  };
  await query("UPDATE tasks SET progress=$1, updated_at=now() WHERE id=$2", [
    progress,
    taskId,
  ]);

  orchestratorEvents.emit("node:completed", { taskId, nodeId, output });
  await pushEventToReplay(taskId, {
    event: "node:completed",
    taskId,
    nodeId,
    output,
    ts: new Date().toISOString(),
  });

  let dag: any = null;
  const workflowId = t.rows[0]?.workflow_id;
  if (workflowId) {
    const w = await query("SELECT dag FROM workflows WHERE id=$1", [
      workflowId,
    ]);
    dag = w.rowCount ? w.rows[0].dag : null;
  }

  if (!dag) return;

  const edges: any[] = dag.edges || [];
  const dependents = edges.filter((e) => e[0] === nodeId).map((e) => e[1]);

  for (const dep of dependents) {
    const parents = edges.filter((e) => e[1] === dep).map((e) => e[0]);
    let allReady = true;
    for (const p of parents) {
      const t2 = await query("SELECT progress FROM tasks WHERE id=$1", [
        taskId,
      ]);
      const progress2 = t2.rows[0].progress || {};
      if (!progress2[p] || progress2[p].status !== "completed") {
        allReady = false;
        break;
      }
    }

    if (allReady) {
      const parentResults = [];
      for (const p of parents) {
        const res = await query(
          "SELECT payload FROM task_results WHERE task_id=$1 AND node_id=$2 ORDER BY created_at DESC LIMIT 1",
          [taskId, p]
        );
        if (res.rowCount) parentResults.push(res.rows[0].payload);
      }
      const mergedInput = {
        parents: parentResults,
        mergedAt: new Date().toISOString(),
      };
      try {
        await enqueueNode(taskId, dep, mergedInput, dag);
      } catch (err: any) {
        const t3 = await query("SELECT progress FROM tasks WHERE id=$1", [
          taskId,
        ]);
        const progress3 = t3.rows[0].progress || {};
        progress3[dep] = { status: "failed", reason: err.message };
        await query(
          "UPDATE tasks SET progress=$1, updated_at=now() WHERE id=$2",
          [progress3, taskId]
        );
      }
    }
  }

  if (nodeId === dag.exit) {
    await query("UPDATE tasks SET state=$1, updated_at=now() WHERE id=$2", [
      "completed",
      taskId,
    ]);
    orchestratorEvents.emit("task:completed", { taskId });
    await pushEventToReplay(taskId, {
      event: "task:completed",
      taskId,
      ts: new Date().toISOString(),
    });
  }
}

export async function handleNodeFailed(
  taskId: string,
  nodeId: string,
  agentId: string,
  err: any
) {
  const t = await query("SELECT progress FROM tasks WHERE id=$1", [taskId]);
  const progress = t.rows[0].progress || {};
  progress[nodeId] = {
    status: "failed",
    failedAt: new Date().toISOString(),
    error: (err && err.message) || String(err),
    agentId,
  };
  await query(
    "UPDATE tasks SET progress=$1, state=$2, updated_at=now() WHERE id=$3",
    [progress, "failed", taskId]
  );

  if (agentId) {
    await markAgentFailure(agentId);
  }

  orchestratorEvents.emit("node:failed", {
    taskId,
    nodeId,
    agentId,
    error: err,
  });
  await pushEventToReplay(taskId, {
    event: "node:failed",
    taskId,
    nodeId,
    agentId,
    error: err && err.message,
    ts: new Date().toISOString(),
  });
}
