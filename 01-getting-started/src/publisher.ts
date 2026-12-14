import {
  classicQueue,
  connect,
  createChannel,
  log,
  publishJson,
  resetQueues,
  run,
  sleep,
} from "./lib/rabbit";

const QUEUE = "tasks";
const MESSAGE_COUNT = 1;
const PUBLISH_DELAY_MS = 1000;

run(async () => {
  const connection = await connect();
  const options = classicQueue();
  await resetQueues(connection, [{ name: QUEUE, options }]);
  const channel = await createChannel(connection);

  for (let index = 1; index <= MESSAGE_COUNT; index += 1) {
    const invoiceNumber = Math.floor(100000 + Math.random() * 900000);
    publishJson(channel, QUEUE, {
      invoiceNumber,
      description: `Generate invoice ${invoiceNumber}`,
    });
    log(
      "getting-started",
      `published ${index}/${MESSAGE_COUNT}: invoice ${invoiceNumber}`,
    );
    if (index < MESSAGE_COUNT) await sleep(PUBLISH_DELAY_MS);
  }

  await channel.close();
  await connection.close();
});
