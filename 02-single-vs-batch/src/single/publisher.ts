import { randomOrder } from "../lib/sample-data";
import {
  classicQueue,
  connect,
  createConfirmChannel,
  formatRate,
  log,
  publishJson,
  resetQueues,
  run,
} from "../lib/rabbit";

const QUEUE = "single.events";
const MESSAGE_COUNT = 10_000;
const LOG_EVERY = 1_000;

run(async () => {
  const connection = await connect();
  const options = classicQueue();
  await resetQueues(connection, [{ name: QUEUE, options }]);
  const channel = await createConfirmChannel(connection);
  const started = Date.now();

  for (let index = 1; index <= MESSAGE_COUNT; index += 1) {
    publishJson(channel, QUEUE, randomOrder());
    if (index % LOG_EVERY === 0) {
      log("single", `published ${index}/${MESSAGE_COUNT}`);
    }
  }

  await channel.waitForConfirms();
  log("single", `published ${formatRate(MESSAGE_COUNT, Date.now() - started)}`);
  await channel.close();
  await connection.close();
});
