import express from "express";
import dotenv from "dotenv";
import bodyParser from "body-parser";
import { query } from "./db";
import { submitTask, orchestratorEvents } from "./orchestrator";
import { refreshCapabilityCache } from "./utils";
import "./migrations-run";
import WebSocket, { WebSocketServer } from "ws";
import { globalRedis } from "./queue";
import { getReplayEvents, pushEventToReplay } from "./cache";
dotenv.config();

const app = express();
app.use(bodyParser.json());

app.post("/agents/register", async (req, res) => {
  const { name, type, capabilities, resources, endpoint } = req.body;
  const r = await query(
    "INSERT INTO agents(name,type,capabilities,resources,endpoint,status,last_heartbeat) VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id",
    [name, type, capabilities, resources, endpoint, "healthy", new Date()]
  );
  res.json({ id: r.rows[0].id });
});

app.post("/agents/heartbeat", async (req, res) => {
  const { id } = req.body;
  if (!id) return res.status(400).json({ error: "id required" });
  await query("UPDATE agents SET last_heartbeat=now(), status=$1 WHERE id=$2", [
    "healthy",
    id,
  ]);
  res.json({ ok: true });
});

app.get("/agents/health", async (req, res) => {
  const rows = await query(
    "SELECT id,name,type,status,last_heartbeat,capabilities,resources FROM agents"
  );
  const agents = [];
  for (const a of rows.rows) {
    const blocked = await globalRedis.get(`agent:block:${a.id}`);
    const errors = await globalRedis.get(`agent:errors:${a.id}`);
    agents.push({ ...a, blocked: !!blocked, errors: Number(errors || 0) });
  }
  res.json({ agents });
});

app.post("/workflow/create", async (req, res) => {
  const { name, dag } = req.body;
  if (!name || !dag)
    return res.status(400).json({ error: "name and dag required" });
  const r = await query(
    "INSERT INTO workflows(name,dag) VALUES($1,$2) RETURNING id",
    [name, dag]
  );
  res.json({ id: r.rows[0].id });
});

app.post("/task/submit", async (req, res) => {
  const { workflow_id, dag, input } = req.body;
  try {
    const id = await submitTask(workflow_id, dag, input);
    res.json({ taskId: id });
  } catch (err: any) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/task/:id/status", async (req, res) => {
  const id = req.params.id;
  const r = await query(
    "SELECT id,state,input,progress,result_location,created_at,updated_at,workflow_id FROM tasks WHERE id=$1",
    [id]
  );
  if (r.rowCount === 0) return res.status(404).json({ error: "not found" });
  const results = await query(
    "SELECT node_id,payload,created_at FROM task_results WHERE task_id=$1 ORDER BY created_at",
    [id]
  );
  res.json({ task: r.rows[0], results: results.rows });
});

app.get("/", (req, res) => res.send("AI Agent Orchestrator up"));

const PORT = Number(process.env.PORT || 4000);
const server = app.listen(PORT, async () => {
  console.log(`API listening on ${PORT}`);
  await refreshCapabilityCache();
});

const wss = new WebSocketServer({ server, path: "/ws" });
const clients = new Map<WebSocket, { subscribedTask?: string }>();

wss.on("connection", async (ws, req) => {
  clients.set(ws, {});
  ws.on("message", async (msg) => {
    try {
      const m = JSON.parse(String(msg));
      if (m.subscribe && m.taskId) {
        clients.set(ws, { subscribedTask: m.taskId });
        const events = await getReplayEvents(m.taskId);
        for (const e of events.reverse()) {
          if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(e));
        }
      }
    } catch (e) {}
  });
  ws.on("close", () => clients.delete(ws));
});

function broadcastToTaskClients(event: string, payload: any) {
  const message = JSON.stringify({ event, payload });
  for (const [ws, meta] of clients) {
    if (
      meta.subscribedTask &&
      payload.taskId &&
      meta.subscribedTask === payload.taskId
    ) {
      if (ws.readyState === WebSocket.OPEN) ws.send(message);
    }
  }
}

orchestratorEvents.on("node:queued", (p) => {
  broadcastToTaskClients("node:queued", p);
  pushEventToReplay(p.taskId, {
    event: "node:queued",
    payload: p,
    taskId: p.taskId,
    ts: new Date().toISOString(),
  });
});
orchestratorEvents.on("node:completed", (p) => {
  broadcastToTaskClients("node:completed", p);
  pushEventToReplay(p.taskId, {
    event: "node:completed",
    payload: p,
    taskId: p.taskId,
    ts: new Date().toISOString(),
  });
});
orchestratorEvents.on("node:failed", (p) => {
  broadcastToTaskClients("node:failed", p);
  pushEventToReplay(p.taskId, {
    event: "node:failed",
    payload: p,
    taskId: p.taskId,
    ts: new Date().toISOString(),
  });
});
orchestratorEvents.on("task:completed", (p) => {
  broadcastToTaskClients("task:completed", p);
  pushEventToReplay(p.taskId, {
    event: "task:completed",
    payload: p,
    taskId: p.taskId,
    ts: new Date().toISOString(),
  });
});
orchestratorEvents.on("task:failed", (p) => {
  broadcastToTaskClients("task:failed", p);
  pushEventToReplay(p.taskId, {
    event: "task:failed",
    payload: p,
    taskId: p.taskId,
    ts: new Date().toISOString(),
  });
});

const sub = globalRedis.duplicate();
sub.connect().then(() => {
  sub.psubscribe("job:progress:*", (err, count) => {});
  sub.on("pmessage", (pattern, channel, message) => {
    try {
      const data = JSON.parse(message);
      const parts = channel.split(":");
      const taskId = parts[2];
      broadcastToTaskClients("node:progress", { taskId, ...data });
      pushEventToReplay(taskId, {
        event: "node:progress",
        payload: data,
        taskId,
        ts: new Date().toISOString(),
      });
    } catch (e) {}
  });
});
