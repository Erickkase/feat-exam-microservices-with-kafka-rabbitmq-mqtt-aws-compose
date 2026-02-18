const express = require("express");
const amqp = require("amqplib");
const mqtt = require("mqtt");

const app = express();

const RABBIT_URL = process.env.RABBIT_URL || "amqp://rabbitmq:5672";
const MQTT_URL = process.env.MQTT_URL || "mqtt://mosquitto:1883";
const QUEUE = "payment-jobs";

const mqttClient = mqtt.connect(MQTT_URL);

app.get("/health", (req, res) => res.json({ ok: true, service: "notifications-service" }));

async function start() {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();
  await ch.assertQueue(QUEUE, { durable: true });

  ch.consume(
    QUEUE,
    (msg) => {
      if (!msg) return;
      const job = JSON.parse(msg.content.toString());

      console.log("📩 Processing job:", job);

      if (job.type === "process_payment") {
        mqttClient.publish(`orders/${job.orderId}/status`, "PAID");
        console.log(`📡 MQTT -> orders/${job.orderId}/status = PAID`);
      }

      ch.ack(msg);
    },
    { noAck: false }
  );

  console.log("notifications-service consuming RabbitMQ and publishing MQTT");
}

start().catch((e) => console.error("notifications-service error:", e));

const PORT = process.env.PORT || 3003;
app.listen(PORT, () => console.log(`notifications-service on ${PORT}`));
