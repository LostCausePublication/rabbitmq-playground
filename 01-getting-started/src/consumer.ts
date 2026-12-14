import type { ConsumeMessage } from "amqplib";
import {
  classicQueue,
  connect,
  createChannel,
  log,
  onShutdown,
  parseJson,
  run,
  sleep,
} from "./lib/rabbit";

const QUEUE = "tasks";
const CONSUMER_DELAY_MS = 1_000;

type Task = {
  invoiceNumber: number;
  description: string;
};

run(async () => {
  const connection = await connect();
  const channel = await createChannel(connection);
  await channel.assertQueue(QUEUE, classicQueue());
  await channel.prefetch(1);
  onShutdown(async () => {
    await channel.close();
    await connection.close();
  });

  log("getting-started", `waiting on ${QUEUE}`);
  await channel.consume(QUEUE, (message) => {
    if (!message) return;
    void handle(message).catch((error: unknown) => {
      console.error(error);
      process.exit(1);
    });
  });

  async function handle(message: ConsumeMessage) {
    const task = parseJson<Task>(message);
    log(
      "getting-started",
      `received invoice ${task.invoiceNumber}: ${task.description}`,
    );
    await sleep(CONSUMER_DELAY_MS);
    channel.ack(message);
    log("getting-started", `finished invoice ${task.invoiceNumber}`);
  }
});
