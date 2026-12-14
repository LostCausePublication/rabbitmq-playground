import type { ConsumeMessage } from "amqplib";
import { closePool, getPool } from "../lib/db";
import type { OrderEvent } from "../lib/sample-data";
import {
  classicQueue,
  connect,
  createChannel,
  formatRate,
  log,
  onShutdown,
  parseJson,
  run,
} from "../lib/rabbit";

const QUEUE = "batch.events";
const TABLE = "batch_events";
const ORDER_COUNT = 10_000;

run(async () => {
  const pool = getPool();
  await pool.query(`
    CREATE TABLE IF NOT EXISTS ${TABLE} (
      id BIGSERIAL PRIMARY KEY,
      event_id TEXT NOT NULL UNIQUE,
      customer_name TEXT NOT NULL,
      email TEXT NOT NULL,
      city TEXT NOT NULL,
      product TEXT NOT NULL,
      amount NUMERIC(10, 2) NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
  `);
  await pool.query(`TRUNCATE ${TABLE}`);

  const connection = await connect();
  const channel = await createChannel(connection);
  await channel.assertQueue(QUEUE, classicQueue());
  await channel.prefetch(1);
  onShutdown(async () => {
    await channel.close();
    await connection.close();
    await closePool();
  });

  let processed = 0;
  let startedAt = 0;

  log("batch", `waiting on ${QUEUE}`);
  await channel.consume(QUEUE, (message) => {
    if (!message) return;
    void handle(message).catch((error: unknown) => {
      console.error(error);
      process.exit(1);
    });
  });

  async function handle(message: ConsumeMessage) {
    if (processed === 0) startedAt = Date.now();
    const orders = parseJson<OrderEvent[]>(message);
    const values: unknown[] = [];
    const rows = orders.map((order, index) => {
      const offset = index * 6;
      values.push(
        order.eventId,
        order.customerName,
        order.email,
        order.city,
        order.product,
        order.amount,
      );
      return `($${offset + 1}, $${offset + 2}, $${offset + 3}, $${offset + 4}, $${offset + 5}, $${offset + 6})`;
    });

    await pool.query(
      `INSERT INTO ${TABLE}
        (event_id, customer_name, email, city, product, amount)
       VALUES ${rows.join(", ")}`,
      values,
    );

    channel.ack(message);
    processed += orders.length;
    log("batch", `inserted array of ${orders.length} (${processed}/${ORDER_COUNT})`);
    if (processed >= ORDER_COUNT) {
      log(
        "batch",
        `processed ${formatRate(processed, Date.now() - startedAt)}`,
      );
    }
  }
});
