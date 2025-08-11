import { Queue } from "bullmq";
import IORedis from "ioredis";
import dotenv from "dotenv";
dotenv.config();

export const redisUrl = process.env.REDIS_URL || "redis://127.0.0.1:6379";
export const globalRedis = new IORedis(redisUrl);

export const jobQueue = new Queue("jobs", {
  connection: globalRedis,
  defaultJobOptions: {
    attempts: 3,
    backoff: { type: "exponential", delay: 2000 },
    removeOnComplete: 1000,
    removeOnFail: 1000,
  },
});

export function enqueueNodeTaskPayload(
  taskId: string,
  nodeId: string,
  payload: any,
  assignedAgentId: string,
  opts: any = {}
) {
  return jobQueue.add(
    "node",
    { taskId, nodeId, payload, assignedAgentId },
    { jobId: `${taskId}:${nodeId}`, ...opts }
  );
}
