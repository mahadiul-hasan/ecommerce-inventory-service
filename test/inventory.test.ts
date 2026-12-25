import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  InventoryError,
  applyAdjust,
  applyReserve,
  availableOf,
  type StockItem,
} from "../src/domain/inventory.js";
import { ForbiddenError } from "../src/rbac/permissions.js";
import { InMemoryInventoryStore } from "../src/repository/inventory-store.js";
import { InventoryService, type SellerActor } from "../src/service/inventory-service.js";

const T0 = new Date("2026-12-25T10:00:00Z");
const KEY = { storeId: "store-1", productId: "product-1", variantId: "variant-1" };
const OWNER: SellerActor = {
  actorId: "seller-1",
  memberships: [{ storeId: "store-1", role: "owner" }],
};

function makeService(clock: () => Date = () => T0) {
  const store = new InMemoryInventoryStore();
  const service = new InventoryService(
    store,
    { reservationTtlMs: 15 * 60 * 1000, defaultLowStockThreshold: 5 },
    clock,
  );
  return { store, service };
}

async function seed(service: InventoryService, onHand = 10, lowStockThreshold = 5) {
  return service.createStockItem(OWNER, { ...KEY, onHand, lowStockThreshold });
}

describe("inventory domain", () => {
  const item: StockItem = {
    id: "stock-1", storeId: "store-1", productId: "product-1", variantId: null,
    onHand: 10, reserved: 4, lowStockThreshold: 5, createdAt: T0, updatedAt: T0,
  };

  test("available = onHand - reserved", () => {
    assert.equal(availableOf(item), 6);
  });

  test("applyReserve rejects overselling and invalid quantities", () => {
    assert.throws(
      () => applyReserve(item, 7, T0),
      (err: unknown) => err instanceof InventoryError && err.code === "INSUFFICIENT_STOCK",
    );
    for (const quantity of [0, -1, 1.5]) {
      assert.throws(
        () => applyReserve(item, quantity, T0),
        (err: unknown) => err instanceof InventoryError && err.code === "INVALID_QUANTITY",
      );
    }
    assert.equal(applyReserve(item, 6, T0).reserved, 10);
  });

  test("applyAdjust cannot drop onHand below reserved", () => {
    assert.throws(
      () => applyAdjust(item, -7, T0), // onHand 3 < reserved 4
      (err: unknown) => err instanceof InventoryError && err.code === "INSUFFICIENT_STOCK",
    );
    assert.equal(applyAdjust(item, -6, T0).onHand, 4);
    assert.equal(applyAdjust(item, 50, T0).onHand, 60);
  });
});

describe("reservations (in-memory store)", () => {
  test("reserve beyond available fails; exact available succeeds", async () => {
    const { service } = makeService();
    await seed(service, 10);
    await assert.rejects(
      service.reserve({ ...KEY, quantity: 11 }),
      (err: unknown) => err instanceof InventoryError && err.code === "INSUFFICIENT_STOCK",
    );
    const { reservation, item } = await service.reserve({ ...KEY, quantity: 10, orderId: "order-1" });
    assert.equal(reservation.status, "active");
    assert.equal(availableOf(item), 0);
  });

  test("sequential reserves cannot oversell", async () => {
    const { service } = makeService();
    await seed(service, 10);
    await service.reserve({ ...KEY, quantity: 6 });
    await assert.rejects(
      service.reserve({ ...KEY, quantity: 5 }),
      (err: unknown) => err instanceof InventoryError && err.code === "INSUFFICIENT_STOCK",
    );
    const { item } = await service.reserve({ ...KEY, quantity: 4 });
    assert.equal(item.reserved, 10);
    assert.equal(availableOf(item), 0);
    await assert.rejects(
      service.reserve({ ...KEY, quantity: 1 }),
      (err: unknown) => err instanceof InventoryError && err.code === "INSUFFICIENT_STOCK",
    );
  });

  test("concurrent-style parallel reserves cannot oversell", async () => {
    const { service } = makeService();
    await seed(service, 10);
    // Fire 20 reserves of 1 at once: exactly 10 may succeed.
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, () => service.reserve({ ...KEY, quantity: 1 })),
    );
    assert.equal(results.filter((r) => r.status === "fulfilled").length, 10);
    assert.equal(results.filter((r) => r.status === "rejected").length, 10);
    const availability = await service.getAvailability(KEY);
    assert.equal(availability?.available, 0);
    assert.equal(availability?.reserved, 10);
  });

  test("release restores availability; double release is rejected", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const { reservation } = await service.reserve({ ...KEY, quantity: 4 });
    const released = await service.releaseReservation(reservation.id);
    assert.equal(released.reservation.status, "released");
    assert.equal(availableOf(released.item), 10);
    await assert.rejects(
      service.releaseReservation(reservation.id),
      (err: unknown) => err instanceof InventoryError && err.code === "RESERVATION_NOT_ACTIVE",
    );
  });

  test("confirm deducts onHand and reserved", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const { reservation } = await service.reserve({ ...KEY, quantity: 4 });
    const confirmed = await service.confirmReservation(reservation.id);
    assert.equal(confirmed.reservation.status, "confirmed");
    assert.equal(confirmed.item.onHand, 6);
    assert.equal(confirmed.item.reserved, 0);
    assert.equal(availableOf(confirmed.item), 6);
    await assert.rejects(
      service.confirmReservation(reservation.id),
      (err: unknown) => err instanceof InventoryError && err.code === "RESERVATION_NOT_ACTIVE",
    );
  });

  test("expired reservations auto-release via the sweep", async () => {
    let now = T0;
    const { service } = makeService(() => now);
    await seed(service, 10);
    const { reservation } = await service.reserve({ ...KEY, quantity: 4, ttlMs: 60_000 });
    assert.equal((await service.getAvailability(KEY))?.available, 6);

    now = new Date(T0.getTime() + 61_000);
    assert.equal(await service.expireReservations(), 1);
    assert.equal((await service.getAvailability(KEY))?.available, 10);
    assert.equal((await service.getReservation(reservation.id))?.status, "expired");
    // Sweeping again is a no-op.
    assert.equal(await service.expireReservations(), 0);
  });

  test("confirming an expired reservation auto-releases and throws EXPIRED", async () => {
    let now = T0;
    const { service } = makeService(() => now);
    await seed(service, 10);
    const { reservation } = await service.reserve({ ...KEY, quantity: 4, ttlMs: 60_000 });
    now = new Date(T0.getTime() + 61_000);
    await assert.rejects(
      service.confirmReservation(reservation.id),
      (err: unknown) => err instanceof InventoryError && err.code === "RESERVATION_EXPIRED",
    );
    assert.equal((await service.getAvailability(KEY))?.available, 10);
    assert.equal((await service.getReservation(reservation.id))?.status, "expired");
  });

  test("reserving unknown stock throws STOCK_NOT_FOUND", async () => {
    const { service } = makeService();
    await assert.rejects(
      service.reserve({ ...KEY, quantity: 1 }),
      (err: unknown) => err instanceof InventoryError && err.code === "STOCK_NOT_FOUND",
    );
  });
});

describe("adjust / return / ledger / low stock", () => {
  test("adjust and return move onHand and are ledger-recorded", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const adjusted = await service.adjustStock(OWNER, { ...KEY, delta: -2, reason: "damaged" });
    assert.equal(adjusted.item.onHand, 8);
    const returned = await service.returnStock(OWNER, { ...KEY, quantity: 1, reason: "customer_return" });
    assert.equal(returned.item.onHand, 9);

    const movements = await service.listMovements(OWNER, { storeId: "store-1", limit: 50, offset: 0 });
    assert.deepEqual(movements.map((m) => m.type), ["adjust", "adjust", "return"]);
    assert.deepEqual(movements.map((m) => m.reason), ["initial_stock", "damaged", "customer_return"]);
    const damage = movements[1]!;
    assert.equal(damage.onHandBefore, 10);
    assert.equal(damage.onHandAfter, 8);
    assert.equal(damage.actorId, "seller-1");
  });

  test("every reservation lifecycle step lands in the ledger with before/after", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const a = await service.reserve({ ...KEY, quantity: 3, orderId: "order-1" });
    const b = await service.reserve({ ...KEY, quantity: 2, orderId: "order-2" });
    await service.releaseReservation(b.reservation.id);
    await service.confirmReservation(a.reservation.id);

    const movements = await service.listMovements(OWNER, { storeId: "store-1", limit: 50, offset: 0 });
    assert.deepEqual(
      movements.map((m) => m.type),
      ["adjust", "reserve", "reserve", "release", "confirm"],
    );
    const confirm = movements[4]!;
    assert.equal(confirm.onHandBefore, 10);
    assert.equal(confirm.onHandAfter, 7);
    assert.equal(confirm.reservedBefore, 3);
    assert.equal(confirm.reservedAfter, 0);
    assert.equal(confirm.reservationId, a.reservation.id);
  });

  test("low-stock query and stock.low event fire on threshold crossing", async () => {
    const { store, service } = makeService();
    await seed(service, 10, 5);
    assert.deepEqual(await service.listLowStock(OWNER, "store-1"), []);

    await service.reserve({ ...KEY, quantity: 4 }); // available 6, still above
    assert.equal(store.events.filter((e) => e.type === "stock.low").length, 0);

    await service.reserve({ ...KEY, quantity: 1 }); // available 5 = threshold
    const low = await service.listLowStock(OWNER, "store-1");
    assert.equal(low.length, 1);
    assert.equal(availableOf(low[0]!), 5);
    const lowEvents = store.events.filter((e) => e.type === "stock.low");
    assert.equal(lowEvents.length, 1);
    assert.equal(lowEvents[0]!.payload.available, 5);

    // Further drops below the threshold do not re-fire the event.
    await service.reserve({ ...KEY, quantity: 1 });
    assert.equal(store.events.filter((e) => e.type === "stock.low").length, 1);
  });

  test("stock.reserved / stock.released events are emitted", async () => {
    const { store, service } = makeService();
    await seed(service, 10);
    const { reservation } = await service.reserve({ ...KEY, quantity: 2, orderId: "order-9" });
    await service.releaseReservation(reservation.id, "order_cancelled");
    assert.deepEqual(
      store.events.map((e) => e.type),
      ["stock.reserved", "stock.released"],
    );
    assert.equal(store.events[0]!.payload.reservationId, reservation.id);
    assert.equal(store.events[1]!.payload.reason, "order_cancelled");
  });

  test("duplicate stock record is rejected; threshold can be updated", async () => {
    const { service } = makeService();
    await seed(service, 10, 5);
    await assert.rejects(
      seed(service, 10, 5),
      (err: unknown) => err instanceof InventoryError && err.code === "STOCK_ALREADY_EXISTS",
    );
    const updated = await service.setLowStockThreshold(OWNER, KEY, 2);
    assert.equal(updated.lowStockThreshold, 2);
  });
});

describe("store-scope authorization", () => {
  test("seller of another store cannot read or adjust this store's stock", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const outsider: SellerActor = {
      actorId: "seller-2",
      memberships: [{ storeId: "store-2", role: "owner" }],
    };
    await assert.rejects(service.listStoreStock(outsider, "store-1", 10, 0), ForbiddenError);
    await assert.rejects(
      service.adjustStock(outsider, { ...KEY, delta: 5, reason: "restock" }),
      ForbiddenError,
    );
    await assert.rejects(service.listLowStock(outsider, "store-1"), ForbiddenError);
    await assert.rejects(
      service.listMovements(outsider, { storeId: "store-1", limit: 10, offset: 0 }),
      ForbiddenError,
    );
  });

  test("staff can read but not adjust; delivery can do neither", async () => {
    const { service } = makeService();
    await seed(service, 10);
    const staff: SellerActor = {
      actorId: "staff-1",
      memberships: [{ storeId: "store-1", role: "staff" }],
    };
    assert.equal((await service.listStoreStock(staff, "store-1", 10, 0)).length, 1);
    await assert.rejects(
      service.adjustStock(staff, { ...KEY, delta: 5, reason: "restock" }),
      ForbiddenError,
    );
    const delivery: SellerActor = {
      actorId: "rider-1",
      memberships: [{ storeId: "store-1", role: "delivery" }],
    };
    await assert.rejects(service.listStoreStock(delivery, "store-1", 10, 0), ForbiddenError);
  });
});
