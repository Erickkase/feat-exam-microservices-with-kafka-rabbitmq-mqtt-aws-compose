const express = require("express");
const { Pool } = require("pg");
const { Kafka } = require("kafkajs");
const mqtt = require("mqtt");

const app = express();
app.use(express.json());

// PostgreSQL connection
const pool = new Pool({
  host: process.env.PG_HOST || "localhost",
  port: process.env.PG_PORT || 5432,
  user: process.env.PG_USER || "postgres",
  password: process.env.PG_PASSWORD || "postgres",
  database: process.env.PG_DB || "appdb",
});

// Kafka setup
const kafka = new Kafka({
  clientId: "orders-service",
  brokers: [(process.env.KAFKA_BROKER || "localhost:9092")],
});

const producer = kafka.producer();

// MQTT setup
const mqttClient = mqtt.connect(process.env.MQTT_URL || "mqtt://localhost:1883");

// Health endpoint
app.get("/health", (req, res) => {
  res.json({ ok: true, service: "orders-service" });
});

// Create order
app.post("/orders", async (req, res) => {
  try {
    const { customerName, amount } = req.body;

    if (!customerName || !amount) {
      return res.status(400).json({ error: "Missing fields" });
    }

    const result = await pool.query(
      "INSERT INTO orders(customer_name, amount, status) VALUES($1,$2,'CREATED') RETURNING *",
      [customerName, amount]
    );

    const order = result.rows[0];

    // Send Kafka event
    await producer.send({
      topic: "order-events",
      messages: [
        { key: String(order.id), value: JSON.stringify({ type: "order.created", order }) },
      ],
    });

    // Publish MQTT status
    mqttClient.publish(`orders/${order.id}/status`, "CREATED");

    res.status(201).json(order);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

const PORT = process.env.PORT || 3001;

// Initialize DB table + Kafka producer
(async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS orders (
      id SERIAL PRIMARY KEY,
      customer_name TEXT NOT NULL,
      amount NUMERIC NOT NULL,
      status TEXT DEFAULT 'CREATED',
      created_at TIMESTAMP DEFAULT NOW()
    );
  `);

  await producer.connect();

  app.listen(PORT, () => {
    console.log(`Orders Service running on port ${PORT}`);
  });
})();
