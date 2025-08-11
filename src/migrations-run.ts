import { query } from "./db";
import fs from "fs";
import path from "path";

async function run() {
  const file = path.join(
    __dirname,
    "..",
    "migrations",
    "001_create_tables.sql"
  );
  const sql = fs.readFileSync(file, "utf8");
  await query(sql);
  console.log("Migrations applied");
}

run().catch((err) => {
  console.error("Migration failed", err);
  process.exit(1);
});
