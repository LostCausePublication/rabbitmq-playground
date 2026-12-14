import "dotenv/config";

export const rabbitUrl =
  process.env.RABBITMQ_URL ?? "amqp://guest:guest@localhost:5672";

export const databaseUrl =
  process.env.DATABASE_URL ??
  "postgres://playground:playground@localhost:5432/playground";
