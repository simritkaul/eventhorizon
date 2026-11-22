import { Kafka, logLevel } from "kafkajs";

interface OrderCreatedView {
  eventType: string;
  data: {
    orderId: string;
    customerId: string;
  };
}

async function main(groupId: string): Promise<void> {
  const kafka = new Kafka({
    clientId: `eh-${groupId}`,
    brokers: ["localhost:9092"],
    logLevel: logLevel.WARN,
  });

  const consumer = kafka.consumer({
    groupId,
  });

  await consumer.connect();
  await consumer.subscribe({
    topic: "orders.created",
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      if (message.value === null) return;
      const event = JSON.parse(message.value.toString()) as OrderCreatedView;
      console.log(
        `[${groupId}] p${partition} offset=${message.offset} key=${message.key?.toString()} -> ${event.eventType} order=${event.data.orderId} customer=${event.data.customerId}`,
      );
    },
  });
}

const groupId = process.argv[2];
if (!groupId) {
  console.error("usage: tsx src/consumer-events.ts <groupId>");
  process.exit(1);
}

main(groupId).catch((err) => {
  console.error(err);
  process.exit(1);
});
