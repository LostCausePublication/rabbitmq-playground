import "dotenv/config";

export const rabbitUrl =
  process.env.RABBITMQ_URL ?? "amqp://guest:guest@localhost:5672";
