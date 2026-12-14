import { Pool } from "pg";
import { databaseUrl } from "./config";

let pool: Pool | undefined;

export function getPool() {
  pool ??= new Pool({ connectionString: databaseUrl });
  return pool;
}

export async function closePool() {
  if (!pool) return;
  await pool.end();
  pool = undefined;
}
