import { query } from "./db";
import { globalRedis } from "./queue";

type AgentRow = {
  id: string;
  name: string;
  type: string;
  capabilities: any;
  resources: any;
  status: string;
  last_heartbeat: string;
};

let capabilityCache: { ts: number; agents: AgentRow[] } = { ts: 0, agents: [] };

export async function refreshCapabilityCache(ttlMs = 2000) {
  const now = Date.now();
  if (now - capabilityCache.ts < ttlMs && capabilityCache.agents.length)
    return capabilityCache.agents;
  const res = await query(
    "SELECT id, name, type, capabilities, resources, status, last_heartbeat FROM agents WHERE status <> $1",
    ["down"]
  );
  capabilityCache = { ts: now, agents: res.rows };
  return capabilityCache.agents;
}

export async function findAgentFor(nodeFilter: any) {
  const agents = await refreshCapabilityCache();
  for (const a of agents) {
    const blocked = await isAgentBlocked(a.id);
    if (blocked) continue;
    const caps = a.capabilities || {};
    if (caps.type === nodeFilter.type || a.type === nodeFilter.type) {
      if (nodeFilter.resources) {
        const resReq = nodeFilter.resources;
        const resHave = a.resources || {};
        let ok = true;
        if (resReq.gpu && (!resHave.gpu || resHave.gpu < resReq.gpu))
          ok = false;
        if (
          resReq.memory_mb &&
          (!resHave.memory_mb || resHave.memory_mb < resReq.memory_mb)
        )
          ok = false;
        if (!ok) continue;
      }
      return a;
    }
  }
  return null;
}

export async function markAgentFailure(agentId: string) {
  const key = `agent:errors:${agentId}`;
  const errCount = await globalRedis.incr(key);
  if (errCount === 1) await globalRedis.expire(key, 60);
  if (errCount >= 5) {
    await globalRedis.set(`agent:block:${agentId}`, "1", "EX", 120);
  }
}

export async function resetAgentFailures(agentId: string) {
  await globalRedis.del(`agent:errors:${agentId}`);
  await globalRedis.del(`agent:block:${agentId}`);
}

export async function isAgentBlocked(agentId: string) {
  const v = await globalRedis.get(`agent:block:${agentId}`);
  return !!v;
}
