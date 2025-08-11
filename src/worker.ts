import { Worker, Job } from "bullmq";
import dotenv from "dotenv";
import { handleNodeComplete, handleNodeFailed } from "./orchestrator";
import { globalRedis } from "./queue";
import { v4 as uuidv4 } from "uuid";
dotenv.config();

const AGENT_ID = process.env.AGENT_ID;
if (!AGENT_ID) {
  console.error(
    "Please set AGENT_ID env variable for this worker: AGENT_ID=<agent-uuid> npm run worker"
  );
  process.exit(1);
}

const redisUrl = process.env.REDIS_URL || "redis://127.0.0.1:6379";
console.log(`Worker starting for agent ${AGENT_ID}`);

const worker = new Worker(
  "jobs",
  async (job: Job) => {
    if (job.name !== "node") return;
    const { taskId, nodeId, payload, assignedAgentId } = job.data;
    if (assignedAgentId !== AGENT_ID) {
      return;
    }

    console.log(`agent ${AGENT_ID} - processing task=${taskId} node=${nodeId}`);
    await job.updateProgress(0);

    const duration = Math.min(
      90_000,
      30_000 + Math.floor(Math.random() * 60_000)
    );
    const step = 5000;
    const steps = Math.max(1, Math.floor(duration / step));
    try {
      for (let i = 0; i < steps; i++) {
        const p = Math.round(((i + 1) / steps) * 100);
        await job.updateProgress(p);
        await globalRedis.publish(
          `job:progress:${taskId}`,
          JSON.stringify({ nodeId, agentId: AGENT_ID, progress: p })
        );
        await new Promise((r) => setTimeout(r, step));
      }

      const output = {
        id: uuidv4(),
        nodeId,
        content: `Output of ${nodeId} from agent ${AGENT_ID}`,
        meta: { processedAt: new Date().toISOString(), agent: AGENT_ID },
        payload,
      };

      await handleNodeComplete(taskId, nodeId, output);
      console.log(`agent ${AGENT_ID} - completed ${taskId}:${nodeId}`);
      return output;
    } catch (err: any) {
      console.error(`agent ${AGENT_ID} - failed ${taskId}:${nodeId}`, err);
      await handleNodeFailed(taskId, nodeId, AGENT_ID, err);
      throw err;
    }
  },
  { connection: globalRedis }
);

worker.on("completed", (job) => console.log("bull job completed", job.id));
worker.on("failed", (job, err) =>
  console.error("bull job failed", job?.id, err?.message || err)
);
