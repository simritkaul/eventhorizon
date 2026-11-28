export interface OrderItem {
  sku: string;
  quantity: number;
  unitPriceCents: number;
}

// The part of OrderCreated this service reads - copied from Order Service
export interface OrderCreatedEvent {
  eventId: string;
  eventType: "OrderCreated";
  occurredAt: string;
  data: {
    orderId: string;
    customerId: string;
    items: OrderItem[];
    totalCents: number;
  };
}

export type InventoryEvent =
  | {
      eventId: string;
      eventType: "InventoryReserved";
      occurredAt: string;
      data: { orderId: string };
    }
  | {
      eventId: string;
      eventType: "InventoryRejected";
      occurredAt: string;
      data: { orderId: string; reason: string };
    };
