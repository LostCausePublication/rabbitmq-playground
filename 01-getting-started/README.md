# Getting started

A publisher sends one invoice task to the `tasks` queue. A consumer receives it, waits briefly, and acknowledges it. RabbitMQ runs locally from Docker (`rabbitmq:4-management` on ports 5672 and 15672).

- [Blog post](https://lostcause.dev/blog/rabbitmq-basics-overview-and-local-setup-with-docker/)
- [YouTube Video](https://www.youtube.com/watch?v=ibg0ghMkk8U)

## Run

From this folder:

```bash
cp .env.example .env
docker compose up -d
npm install
```

In one terminal:

```bash
npm run consumer
```

In another:

```bash
npm run publisher
```

Management UI: http://localhost:15672 (`guest` / `guest`).
