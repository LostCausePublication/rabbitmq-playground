import { randomOrder, type OrderEvent } from "../lib/sample-data";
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

const QUEUE = "batch.events";
const ORDER_COUNT = 10_000;
const BATCH_SIZE = 100;

run(async () => {
  const connection = await connect();
  const options = classicQueue();
  await resetQueues(connection, [{ name: QUEUE, options }]);
  const channel = await createConfirmChannel(connection);
  const started = Date.now();

  let published = 0;
  while (published < ORDER_COUNT) {
    const orders: OrderEvent[] = [];
    const size = Math.min(BATCH_SIZE, ORDER_COUNT - published);
    for (let index = 0; index < size; index += 1) {
      orders.push(randomOrder());
    }
    publishJson(channel, QUEUE, orders);
    published += orders.length;
    log("batch", `published array of ${orders.length} (${published}/${ORDER_COUNT})`);
  }

  await channel.waitForConfirms();
  log("batch", `published ${formatRate(ORDER_COUNT, Date.now() - started)}`);
  await channel.close();
  await connection.close();
});
