const express = require("express");
const { Kafka } = require("kafkajs");
const amqp = require("amqplib");

const app = express();

const KAFKA_BROKER = process.env.KAFKA_BROKER || "kafka:9092";
const RABBIT_URL = process.env.RABBIT_URL || "amqp://rabbitmq:5672";
const QUEUE = "payment-jobs";

app.get("/health", (req, res) => res.json({ ok: true, service: "payments-service" }));

async function start() {
  // RabbitMQ channel
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();
  await ch.assertQueue(QUEUE, { durable: true });

  // Kafka consumer
  const kafka = new Kafka({ clientId: "payments-service", brokers: [KAFKA_BROKER] });
  const consumer = kafka.consumer({ groupId: "payments-group" });

  await consumer.connect();
  await consumer.subscribe({ topic: "order-events", fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const payload = JSON.parse(message.value.toString());

      if (payload.type === "order.created") {
        const job = {
          type: "process_payment",
          orderId: payload.order.id,
          amount: payload.order.amount,
        };

        ch.sendToQueue(QUEUE, Buffer.from(JSON.stringify(job)), { persistent: true });
        console.log("✅ Enqueued payment job:", job);
      }
    },
  });

  console.log("payments-service consuming Kafka and producing RabbitMQ jobs");
}

start().catch((e) => console.error("payments-service error:", e));

const PORT = process.env.PORT || 3002;
app.listen(PORT, () => console.log(`payments-service on ${PORT}`));
