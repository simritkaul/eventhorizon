import { Kafka, Partitioners } from "kafkajs";
import { randomUUID } from "node:crypto";
import type { InventoryEvent, OrderCreatedEvent, OrderItem } from "./events.js";

const stock = new Map<string, number>([
  ["sku-1", 5],
  ["sku-2", 2],
]);

type Reservation = { ok: true } | { ok: false; reason: string };

function tryReserve(items: OrderItem[]): Reservation {
  console.log(
    "stock:",
    JSON.stringify(Object.fromEntries(stock)),
    "items:",
    JSON.stringify(items),
  );
  for (const item of items) {
    if ((stock.get(item.sku) ?? 0) < item.quantity) {
      return { ok: false, reason: `insufficient stock for ${item.sku}` };
    }
  }

  for (const item of items) {
    stock.set(item.sku, (stock.get(item.sku) ?? 0) - item.quantity);
  }

  return { ok: true };
}

async function main(): Promise<undefined> {
  const kafka = new Kafka({
    clientId: "inventory-service",
    brokers: ["localhost: 9092"],
  });

  const consumer = kafka.consumer({ groupId: "inventory-service" });
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
  });

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: "orders.created", fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      if (message.value === null) return;

      const order = JSON.parse(message.value.toString()) as OrderCreatedEvent;
      const { orderId } = order.data;

      const result = tryReserve(order.data.items);
      const base = {
        eventId: randomUUID(),
        occurredAt: new Date().toISOString(),
      };
      const out: InventoryEvent = result.ok
        ? { ...base, eventType: "InventoryReserved", data: { orderId } }
        : {
            ...base,
            eventType: "InventoryRejected",
            data: { orderId, reason: result.reason },
          };

      await producer.send({
        topic: "inventory.events",
        messages: [{ key: orderId, value: JSON.stringify(out) }],
      });

      console.log(
        `in p${partition} off=${message.offset} order=${orderId} -> ${out.eventType}`,
        JSON.stringify(Object.fromEntries(stock)),
      );
    },
  });

  async function shutdown() {
    await producer.disconnect();
    await consumer.disconnect();
    process.exit(0);
  }

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
