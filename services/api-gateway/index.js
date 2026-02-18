const express = require("express");
const axios = require("axios");

const app = express();
app.use(express.json());

const ORDERS_URL = process.env.ORDERS_URL || "http://orders-service:3001";

app.get("/health", (req, res) => {
  res.json({ ok: true, service: "api-gateway" });
});

app.post("/orders", async (req, res) => {
  try {
    const response = await axios.post(`${ORDERS_URL}/orders`, req.body);
    res.status(response.status).json(response.data);
  } catch (error) {
    res.status(500).json({ error: "gateway_error", detail: error.message });
  }
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(`API Gateway running on port ${PORT}`);
});
