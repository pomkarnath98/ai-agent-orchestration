import { globalRedis } from "./queue";
import dotenv from "dotenv";
dotenv.config();

const REPLAY_TTL = Number(process.env.WS_REPLAY_LIST_TTL);

export async function pushEventToReplay(taskId: string, event: any) {
  const key = `ws:replay:${taskId}`;
  await globalRedis.lpush(key, JSON.stringify(event));
  await globalRedis.ltrim(key, 0, 199);
  await globalRedis.expire(key, REPLAY_TTL);
}

export async function getReplayEvents(taskId: string, limit = 200) {
  const key = `ws:replay:${taskId}`;
  const items = await globalRedis.lrange(key, 0, limit - 1);
  return items.map((it) => JSON.parse(it));
}
