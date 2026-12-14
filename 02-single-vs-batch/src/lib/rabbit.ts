import amqp, {
  type Channel,
  type ChannelModel,
  type ConfirmChannel,
  type ConsumeMessage,
  type Options,
} from "amqplib";
import { rabbitUrl } from "./config";

export function log(scope: string, message: string) {
  const stamp = new Date().toISOString().slice(11, 23);
  console.log(`${stamp} [${scope}] ${message}`);
}

export function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function formatRate(count: number, elapsedMs: number) {
  const seconds = elapsedMs / 1000;
  const rate = seconds === 0 ? count : count / seconds;
  return `${count} in ${elapsedMs}ms (${rate.toFixed(1)} msg/s)`;
}

export function run(main: () => Promise<void>) {
  main().catch((error: unknown) => {
    console.error(error);
    process.exit(1);
  });
}

export function onShutdown(close: () => Promise<void>) {
  const stop = () => {
    close()
      .catch((error: unknown) => {
        console.error(error);
      })
      .finally(() => {
        process.exit(0);
      });
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
}

export async function connect(): Promise<ChannelModel> {
  const connection = await amqp.connect(rabbitUrl);
  connection.on("error", (error: Error) => {
    console.error("RabbitMQ connection error", error);
  });
  return connection;
}

export async function createChannel(connection: ChannelModel): Promise<Channel> {
  const channel = await connection.createChannel();
  channel.on("error", (error: Error) => {
    console.error("RabbitMQ channel error", error);
  });
  return channel;
}

export async function createConfirmChannel(
  connection: ChannelModel,
): Promise<ConfirmChannel> {
  const channel = await connection.createConfirmChannel();
  channel.on("error", (error: Error) => {
    console.error("RabbitMQ channel error", error);
  });
  return channel;
}

export function classicQueue(
  extraArguments: Record<string, string | number> = {},
): Options.AssertQueue {
  return {
    durable: true,
    arguments: {
      "x-queue-type": "classic",
      ...extraArguments,
    },
  };
}

export function publishJson(channel: Channel, queue: string, body: unknown) {
  const payload = Buffer.from(JSON.stringify(body));
  channel.sendToQueue(queue, payload, {
    persistent: true,
    contentType: "application/json",
  });
  return payload.length;
}

export function parseJson<T>(message: ConsumeMessage): T {
  return JSON.parse(message.content.toString()) as T;
}

export async function resetQueues(
  connection: ChannelModel,
  queues: { name: string; options: Options.AssertQueue }[],
) {
  for (const queue of queues) {
    await resetQueue(connection, queue.name, queue.options);
  }
}

async function resetQueue(
  connection: ChannelModel,
  name: string,
  options: Options.AssertQueue,
) {
  const channel = await connection.createChannel();
  channel.on("error", () => {});
  try {
    await channel.assertQueue(name, options);
    await channel.purgeQueue(name);
    await channel.close();
  } catch (error) {
    if (!isPreconditionFailed(error)) throw error;
    await recreateQueue(connection, name, options);
  }
}

async function recreateQueue(
  connection: ChannelModel,
  name: string,
  options: Options.AssertQueue,
) {
  const remover = await connection.createChannel();
  remover.on("error", () => {});
  try {
    await remover.deleteQueue(name);
    await remover.close();
  } catch {
    // deleteQueue closes the channel when the queue is already gone
  }

  const created = await connection.createChannel();
  created.on("error", () => {});
  await created.assertQueue(name, options);
  await created.close();
  log(
    "setup",
    `recreated ${name}; restart the consumer if it was already running`,
  );
}

function isPreconditionFailed(error: unknown) {
  return (
    error instanceof Error && error.message.includes("PRECONDITION_FAILED")
  );
}
