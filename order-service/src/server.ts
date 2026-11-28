import express from "express";
import { Kafka, logLevel, Partitioners } from "kafkajs";
import { randomUUID } from "node:crypto";
import type { OrderCreatedEvent, OrderItem } from "./events.js";

const TOPIC = "orders.created";

type ValidationResult =
  | {
      ok: true;
      customerId: string;
      items: OrderItem[];
    }
  | { ok: false; error: string };

function validateCreateOrder(body: unknown): ValidationResult {
  if (typeof body !== "object" || body === null) {
    return {
      ok: false,
      error: "body must be a JSON object",
    };
  }

  const { customerId, items } = body as Record<string, unknown>;

  if (typeof customerId !== "string" || !customerId.trim().length) {
    return {
      ok: false,
      error: "customerId must be a non-empty string",
    };
  }

  if (!Array.isArray(items) || !items.length) {
    return {
      ok: false,
      error: "items must be a non-empty array",
    };
  }

  const parsed: OrderItem[] = [];

  for (const item of items) {
    if (typeof item !== "object" || item === null) {
      return { ok: false, error: "each item must be an object" };
    }

    const { sku, quantity, unitPriceCents } = item as Record<string, unknown>;
    if (typeof sku !== "string" || !sku.trim().length) {
      return { ok: false, error: "item.sku must be a non-empty string" };
    }

    if (
      typeof quantity !== "number" ||
      !Number.isInteger(quantity) ||
      quantity < 1
    ) {
      return {
        ok: false,
        error: "item.quantity must be an integer >= 1",
      };
    }

    if (
      typeof unitPriceCents !== "number" ||
      !Number.isInteger(unitPriceCents) ||
      unitPriceCents < 0
    ) {
      return {
        ok: false,
        error: "item.unitPriceCents must be an integer >= 0",
      };
    }

    parsed.push({ sku, quantity, unitPriceCents });
  }

  return { ok: true, customerId, items: parsed };
}

async function main(): Promise<void> {
  const kafka = new Kafka({
    clientId: "order-service",
    brokers: ["localhost:9092"],
    logLevel: logLevel.WARN,
  });

  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
  });

  await producer.connect();

  const app = express();
  app.use(express.json());

  app.post("/orders", async (req, res) => {
    const result = validateCreateOrder(req.body);

    if (!result.ok) {
      res.status(400).json({ error: result.error });
      return;
    }

    const orderId = randomUUID();

    const event: OrderCreatedEvent = {
      eventId: randomUUID(),
      eventType: "OrderCreated",
      occurredAt: new Date().toISOString(),
      data: {
        orderId,
        customerId: result.customerId,
        items: result.items,
        totalCents: result.items.reduce(
          (acc, item) => (acc += item.quantity * item.unitPriceCents),
          0,
        ),
      },
    };

    try {
      const metadata = await producer.send({
        topic: TOPIC,
        messages: [{ key: orderId, value: JSON.stringify(event) }],
      });
      console.log("published", JSON.stringify(metadata));
      res.status(202).json({ orderId });
    } catch (err) {
      console.error("publish failed", err);
      res.status(503).json({ error: "could not publish order" });
    }
  });

  const server = app.listen(3000, () => console.log("order service on :3000"));

  async function shutdown() {
    server.close();
    await producer.disconnect();
    process.exit(0);
  }

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
