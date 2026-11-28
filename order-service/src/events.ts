export interface OrderItem {
  sku: string;
  quantity: number;
  unitPriceCents: number;
}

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
