import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import * as grpc from "@grpc/grpc-js";
import { InMemoryInventoryStore } from "../src/repository/inventory-store.js";
import { InventoryService } from "../src/service/inventory-service.js";
import {
  createInventoryClient,
  startInventoryGrpcServer,
  type RunningGrpcServer,
} from "../src/grpc/server.js";
import {
  EVENTS_EXCHANGE,
  FakeEventTransport,
  NoopEventPublisher,
  OutboxRelay,
  createEventPublisher,
  normalizeEventPayload,
} from "../src/events/publisher.js";
import {
  ORDER_EVENTS_QUEUE,
  handleOrderStatusChanged,
  startConsumerOnChannel,
  type ConsumerChannel,
  type ConsumerMessage,
} from "../src/events/consumer.js";

// In-process gRPC server on an ephemeral port + real client.

type Client = ReturnType<typeof createInventoryClient>;

function call(
  client: Client,
  method: string,
  request: Record<string, unknown>,
  metadata: Record<string, string> = {},
): Promise<any> {
  const md = new grpc.Metadata();
  for (const [key, value] of Object.entries(metadata)) md.set(key, value);
  return new Promise((resolve, reject) => {
    client[method]!(request, md, (err: grpc.ServiceError | null, res: unknown) => {
      if (err) reject(err);
      else resolve(res);
    });
  });
}

async function expectGrpcError(promise: Promise<unknown>, code: grpc.status): Promise<void> {
  await assert.rejects(promise, (err: unknown) => {
    assert.equal((err as grpc.ServiceError).code, code);
    return true;
  });
}

const SELLER = {
  "x-user-id": "seller-1",
  "x-permissions": "inventory:read,inventory:adjust",
  "x-store-ids": "store-1",
  "x-roles": "seller",
};
const ORDER_CALLER = { "x-permissions": "inventory:reserve" };

describe("inventory gRPC server", () => {
  let running: RunningGrpcServer;
  let client: Client;
  let service: InventoryService;
  const transport = new FakeEventTransport();

  before(async () => {
    const publisher = createEventPublisher({
      producer: "inventory-service",
      rabbitmqUrl: null,
      transport,
    });
    const store = new InMemoryInventoryStore((event) => {
      void publisher.publishDomainEvent(event);
    });
    service = new InventoryService(store, {
      reservationTtlMs: 15 * 60 * 1000,
      defaultLowStockThreshold: 5,
    });
    running = await startInventoryGrpcServer(service, 0);
    client = createInventoryClient(`127.0.0.1:${running.port}`);

    // Seed stock via AdjustStock (positive first adjustment creates it).
    await call(
      client,
      "adjustStock",
      {
        actorUserId: "seller-1",
        storeId: "store-1",
        productId: "prod-1",
        variantId: "",
        quantityDelta: 10,
        reason: "STOCK_ADJUST_REASON_RESTOCK",
        note: "initial",
        lowStockThreshold: 2,
      },
      SELLER,
    );
    await call(
      client,
      "adjustStock",
      {
        actorUserId: "seller-1",
        storeId: "store-1",
        productId: "prod-2",
        quantityDelta: 3,
        reason: "STOCK_ADJUST_REASON_RESTOCK",
      },
      SELLER,
    );
  });

  after(async () => {
    client.close();
    await running.close();
  });

  test("happy path: get/list stock, reserve, confirm by order, movements", async () => {
    const level = await call(client, "getStock", {
      storeId: "store-1",
      productId: "prod-1",
    });
    assert.equal(level.quantityOnHand, 10);
    assert.equal(level.quantityAvailable, 10);
    assert.equal(level.lowStockThreshold, 2);

    const list = await call(
      client,
      "listStock",
      { pagination: { page: 1, pageSize: 10 }, storeId: "store-1" },
      SELLER,
    );
    assert.equal(list.items.length, 2);
    assert.equal(list.pagination.totalItems, "2");

    const reserved = await call(
      client,
      "reserveStock",
      {
        orderId: "order-1",
        items: [
          { storeId: "store-1", productId: "prod-1", quantity: 4 },
          { storeId: "store-1", productId: "prod-2", quantity: 1 },
        ],
        ttlSeconds: 900,
        idempotencyKey: "reserve-order-1",
      },
      ORDER_CALLER,
    );
    assert.equal(reserved.reservations.length, 2);
    assert.equal(reserved.reservations[0].status, "RESERVATION_STATUS_ACTIVE");
    assert.equal(reserved.reservations[0].orderId, "order-1");

    const afterReserve = await call(client, "getStock", {
      storeId: "store-1",
      productId: "prod-1",
    });
    assert.equal(afterReserve.quantityReserved, 4);
    assert.equal(afterReserve.quantityAvailable, 6);

    // stock.reserved events match the master schema payload exactly.
    const reservedEvents = transport.published.filter(
      (m) => m.routingKey === "stock.reserved",
    );
    assert.equal(reservedEvents.length, 2);
    assert.deepEqual(
      Object.keys(reservedEvents[0]!.envelope.payload).sort(),
      ["expiresAt", "orderId", "productId", "quantity", "reservationId", "storeId"],
    );
    assert.equal(reservedEvents[0]!.exchange, EVENTS_EXCHANGE);
    assert.equal(reservedEvents[0]!.options.persistent, true);

    await call(client, "confirmReservation", { orderId: "order-1" }, ORDER_CALLER);
    // Confirm replay is idempotent.
    await call(client, "confirmReservation", { orderId: "order-1" }, ORDER_CALLER);

    const afterConfirm = await call(client, "getStock", {
      storeId: "store-1",
      productId: "prod-1",
    });
    assert.equal(afterConfirm.quantityOnHand, 6);
    assert.equal(afterConfirm.quantityReserved, 0);

    const movements = await call(
      client,
      "listStockMovements",
      {
        pagination: { page: 1, pageSize: 50 },
        storeId: "store-1",
        productId: "prod-1",
        type: "STOCK_MOVEMENT_TYPE_SOLD",
      },
      SELLER,
    );
    assert.equal(movements.movements.length, 1);
    assert.equal(movements.movements[0].quantityDelta, -4);
    assert.equal(movements.movements[0].quantityAfter, 6);
  });

  test("permission denial: other store, missing permission, non-internal reserve", async () => {
    const outsider = { ...SELLER, "x-store-ids": "store-2" };
    await expectGrpcError(
      call(
        client,
        "adjustStock",
        {
          actorUserId: "seller-1",
          storeId: "store-1",
          productId: "prod-1",
          quantityDelta: 5,
          reason: "STOCK_ADJUST_REASON_RESTOCK",
        },
        outsider,
      ),
      grpc.status.PERMISSION_DENIED,
    );
    await expectGrpcError(
      call(
        client,
        "listStock",
        { pagination: { page: 1, pageSize: 10 }, storeId: "store-1" },
        { "x-user-id": "seller-1", "x-store-ids": "store-1" },
      ),
      grpc.status.PERMISSION_DENIED,
    );
    // A customer permission set cannot reserve stock.
    await expectGrpcError(
      call(
        client,
        "reserveStock",
        {
          orderId: "order-x",
          items: [{ storeId: "store-1", productId: "prod-1", quantity: 1 }],
        },
        { "x-user-id": "cust-1", "x-permissions": "cart:read,cart:update" },
      ),
      grpc.status.PERMISSION_DENIED,
    );
  });

  test("insufficient stock: multi-item reserve is all-or-nothing", async () => {
    await expectGrpcError(
      call(
        client,
        "reserveStock",
        {
          orderId: "order-2",
          items: [
            { storeId: "store-1", productId: "prod-1", quantity: 2 },
            { storeId: "store-1", productId: "prod-2", quantity: 99 },
          ],
          idempotencyKey: "reserve-order-2",
        },
        ORDER_CALLER,
      ),
      grpc.status.FAILED_PRECONDITION,
    );
    // Nothing was held for the first item either.
    const level = await call(client, "getStock", { storeId: "store-1", productId: "prod-1" });
    assert.equal(level.quantityReserved, 0);
  });

  test("reserve idempotency: replay returns same reservations, no double hold", async () => {
    const request = {
      orderId: "order-3",
      items: [{ storeId: "store-1", productId: "prod-1", quantity: 2 }],
      idempotencyKey: "reserve-order-3",
    };
    const first = await call(client, "reserveStock", request, ORDER_CALLER);
    const replay = await call(client, "reserveStock", request, ORDER_CALLER);
    assert.equal(
      replay.reservations[0].reservationId,
      first.reservations[0].reservationId,
    );
    const level = await call(client, "getStock", { storeId: "store-1", productId: "prod-1" });
    assert.equal(level.quantityReserved, 2);

    // Release by order is idempotent; unknown order also succeeds.
    await call(
      client,
      "releaseReservation",
      { orderId: "order-3", reason: "order_cancelled" },
      ORDER_CALLER,
    );
    await call(
      client,
      "releaseReservation",
      { orderId: "order-3", reason: "order_cancelled" },
      ORDER_CALLER,
    );
    await call(client, "releaseReservation", { orderId: "no-such-order" }, ORDER_CALLER);
    const afterRelease = await call(client, "getStock", {
      storeId: "store-1",
      productId: "prod-1",
    });
    assert.equal(afterRelease.quantityReserved, 0);

    const releasedEvents = transport.published.filter(
      (m) => m.routingKey === "stock.released",
    );
    assert.ok(releasedEvents.length >= 1);
    assert.equal(releasedEvents[0]!.envelope.payload.reason, "order_cancelled");
    assert.equal(releasedEvents[0]!.envelope.payload.orderId, "order-3");
  });

  test("error mapping: not found and validation", async () => {
    await expectGrpcError(
      call(client, "getStock", { storeId: "store-1", productId: "missing" }),
      grpc.status.NOT_FOUND,
    );
    await expectGrpcError(
      call(client, "releaseReservation", { reservationId: "missing" }, ORDER_CALLER),
      grpc.status.NOT_FOUND,
    );
    await expectGrpcError(
      call(client, "reserveStock", { orderId: "", items: [] }, ORDER_CALLER),
      grpc.status.INVALID_ARGUMENT,
    );
    await expectGrpcError(
      call(
        client,
        "adjustStock",
        {
          storeId: "store-1",
          productId: "prod-1",
          quantityDelta: 0,
          reason: "STOCK_ADJUST_REASON_RESTOCK",
        },
        SELLER,
      ),
      grpc.status.INVALID_ARGUMENT,
    );
  });

  test("order cancelled event releases reservations (idempotent)", async () => {
    await call(
      client,
      "reserveStock",
      {
        orderId: "order-cancel",
        items: [{ storeId: "store-1", productId: "prod-1", quantity: 3 }],
        idempotencyKey: "reserve-order-cancel",
      },
      ORDER_CALLER,
    );
    const envelope = {
      eventId: "22222222-2222-4222-8222-222222222222",
      eventType: "order.status_changed",
      occurredAt: new Date().toISOString(),
      version: 1 as const,
      producer: "order-service",
      payload: {
        orderId: "order-cancel",
        storeId: "store-1",
        customerUserId: "cust-1",
        previousStatus: "pending",
        newStatus: "cancelled",
      },
    };
    const first = await handleOrderStatusChanged(envelope, service);
    assert.equal(first.released, 1);
    const level = await call(client, "getStock", { storeId: "store-1", productId: "prod-1" });
    assert.equal(level.quantityReserved, 0);

    // Redelivery + unknown order + non-cancel status are all no-ops.
    assert.equal((await handleOrderStatusChanged(envelope, service)).released, 0);
    assert.equal(
      (
        await handleOrderStatusChanged(
          { ...envelope, payload: { ...envelope.payload, orderId: "unknown" } },
          service,
        )
      ).released,
      0,
    );
    const ignored = await handleOrderStatusChanged(
      { ...envelope, payload: { ...envelope.payload, newStatus: "confirmed" } },
      service,
    );
    assert.equal(ignored.ignored, true);
  });

  test("low stock list and stock.low event on threshold crossing", async () => {
    // prod-2: onHand 2 after confirm above, threshold 5 -> low.
    const low = await call(
      client,
      "listLowStock",
      { pagination: { page: 1, pageSize: 10 }, storeId: "store-1" },
      SELLER,
    );
    assert.ok(low.items.some((i: any) => i.productId === "prod-2"));

    const before = transport.published.filter((m) => m.routingKey === "stock.low").length;
    // prod-1 available 6, threshold 2: reserving 5 crosses to 1 -> stock.low.
    await call(
      client,
      "reserveStock",
      {
        orderId: "order-low",
        items: [{ storeId: "store-1", productId: "prod-1", quantity: 5 }],
        idempotencyKey: "reserve-order-low",
      },
      ORDER_CALLER,
    );
    const afterCount = transport.published.filter(
      (m) => m.routingKey === "stock.low",
    ).length;
    assert.equal(afterCount, before + 1);
    await call(client, "releaseReservation", { orderId: "order-low" }, ORDER_CALLER);
  });
});

describe("inventory event publisher + consumer channel", () => {
  test("payload normalization matches master schemas", () => {
    assert.deepEqual(
      normalizeEventPayload("stock.released", {
        reservationId: "r1",
        orderId: "o1",
        storeId: "s1",
        productId: "p1",
        variantId: null,
        quantity: 2,
        reason: "reservation_expired",
        onHand: 9,
        available: 7,
      }),
      {
        reservationId: "r1",
        orderId: "o1",
        storeId: "s1",
        productId: "p1",
        quantity: 2,
        reason: "expired",
      },
    );
  });

  test("no RABBITMQ_URL -> no-op logger publisher", async () => {
    const lines: string[] = [];
    const publisher = createEventPublisher({
      producer: "inventory-service",
      rabbitmqUrl: null,
      logger: { log: (msg: string) => lines.push(msg) },
    });
    assert.ok(publisher instanceof NoopEventPublisher);
    await publisher.publish("stock.reserved", { reservationId: "r1" });
    assert.equal(lines.length, 1);
  });

  test("outbox relay publishes with stable eventId and marks rows", async () => {
    const transport = new FakeEventTransport();
    const publisher = createEventPublisher({
      producer: "inventory-service",
      rabbitmqUrl: null,
      transport,
    });
    const marked: string[] = [];
    const fakePool = {
      query: async (sql: string, params?: unknown[]) => {
        if (sql.includes("SELECT")) {
          return {
            rows: [
              {
                id: "33333333-3333-4333-8333-333333333333",
                event_type: "stock.reserved",
                aggregate_id: "item-1",
                payload: {
                  reservationId: "r1",
                  orderId: "o1",
                  storeId: "s1",
                  productId: "p1",
                  quantity: 1,
                  expiresAt: "2026-12-25T01:00:00.000Z",
                  onHand: 10,
                },
                occurred_at: new Date("2026-12-25T00:00:00.000Z"),
              },
            ],
          };
        }
        marked.push(String(params?.[0]));
        return { rows: [] };
      },
    };
    const relay = new OutboxRelay(fakePool as never, publisher, 2000);
    assert.equal(await relay.pollOnce(), 1);
    assert.equal(transport.published[0]!.envelope.eventId, "33333333-3333-4333-8333-333333333333");
    assert.equal("onHand" in transport.published[0]!.envelope.payload, false);
    assert.deepEqual(marked, ["33333333-3333-4333-8333-333333333333"]);
  });

  test("consumer channel: durable queue binding, ack, poison drop, nack-once", async () => {
    const bound: string[] = [];
    const acked: ConsumerMessage[] = [];
    const nacked: Array<{ msg: ConsumerMessage; requeue?: boolean }> = [];
    let deliver: ((msg: ConsumerMessage | null) => void) | null = null;
    const channel: ConsumerChannel = {
      assertExchange: async () => undefined,
      assertQueue: async (queue, options) => {
        bound.push(`${queue}:${JSON.stringify(options)}`);
      },
      bindQueue: async (queue, exchange, routingKey) => {
        bound.push(`${queue}<-${exchange}:${routingKey}`);
      },
      prefetch: async () => undefined,
      consume: async (_queue, onMessage) => {
        deliver = onMessage;
      },
      ack: (msg) => acked.push(msg),
      nack: (msg, _allUpTo, requeue) => nacked.push({ msg, requeue }),
    };

    let failNext = true;
    const fakeService = {
      releaseReservationsByOrder: async () => {
        if (failNext) {
          failNext = false;
          throw new Error("db down");
        }
        return [];
      },
    };
    await startConsumerOnChannel(channel, fakeService as never, {
      log: () => undefined,
      error: () => undefined,
    });
    assert.ok(bound[0]!.startsWith(`${ORDER_EVENTS_QUEUE}:{"durable":true}`));
    assert.equal(
      bound[1],
      `${ORDER_EVENTS_QUEUE}<-${EVENTS_EXCHANGE}:order.status_changed`,
    );

    const cancelled = (redelivered: boolean): ConsumerMessage => ({
      content: Buffer.from(
        JSON.stringify({
          eventType: "order.status_changed",
          payload: { orderId: "o1", newStatus: "cancelled" },
        }),
      ),
      fields: { redelivered },
    });
    const tick = () => new Promise((r) => setTimeout(r, 10));

    deliver!(cancelled(false)); // handler throws -> nack requeue
    await tick();
    assert.equal(nacked.length, 1);
    assert.equal(nacked[0]!.requeue, true);

    deliver!(cancelled(true)); // succeeds now -> ack
    await tick();
    assert.equal(acked.length, 1);

    deliver!({ content: Buffer.from("not json"), fields: {} }); // poison -> ack
    await tick();
    assert.equal(acked.length, 2);
  });
});
