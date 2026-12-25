// Domain models and pure stock logic for inventory-service.
//
// Stock is tracked per store, per product variant:
//   available = onHand - reserved        (never negative, never oversold)
// Reservations hold stock for an in-flight checkout/order and either
// confirm (goods leave: onHand and reserved both drop), release (hold
// cancelled: reserved drops), or expire (auto-release after a TTL).
//
// All functions here are pure (no I/O, clock passed in) so the no-oversell
// rules are unit-testable without a database. The Postgres repository
// enforces the same guard atomically in SQL (conditional UPDATE ...
// WHERE on_hand - reserved >= qty); the in-memory store runs the guard
// and the mutation in one synchronous critical section.

export interface StockItem {
  id: string;
  storeId: string;
  productId: string;
  /** Null = product has no variants (or the default variant). */
  variantId: string | null;
  /** Physical units in the store. */
  onHand: number;
  /** Units held by active reservations. */
  reserved: number;
  /** available <= threshold => low stock (query + stock.low event). */
  lowStockThreshold: number;
  createdAt: Date;
  updatedAt: Date;
}

export function availableOf(item: Pick<StockItem, "onHand" | "reserved">): number {
  return item.onHand - item.reserved;
}

export function isLowStock(item: StockItem): boolean {
  return availableOf(item) <= item.lowStockThreshold;
}

/** True when this change crossed from above the threshold to at/below it. */
export function crossedLowStockThreshold(before: StockItem, after: StockItem): boolean {
  return availableOf(before) > before.lowStockThreshold && isLowStock(after);
}

export type ReservationStatus = "active" | "released" | "confirmed" | "expired";

export interface Reservation {
  id: string;
  stockItemId: string;
  storeId: string;
  productId: string;
  variantId: string | null;
  quantity: number;
  status: ReservationStatus;
  /** Order/checkout reference that owns the hold (order-service id). */
  orderId: string | null;
  expiresAt: Date;
  createdAt: Date;
  updatedAt: Date;
}

export function isReservationExpired(reservation: Reservation, now: Date): boolean {
  return reservation.status === "active" && reservation.expiresAt.getTime() <= now.getTime();
}

export type StockMovementType = "adjust" | "reserve" | "release" | "confirm" | "return";

/**
 * Audit ledger entry: EVERY stock change is recorded with the reason,
 * the actor, and before/after counters, so any balance can be explained
 * and replayed. Movements are append-only.
 */
export interface StockMovement {
  id: string;
  stockItemId: string;
  storeId: string;
  productId: string;
  variantId: string | null;
  type: StockMovementType;
  /** Units involved in the operation (always positive). */
  quantity: number;
  onHandBefore: number;
  onHandAfter: number;
  reservedBefore: number;
  reservedAfter: number;
  reason: string;
  /** User id, or a service name for system actions (e.g. "order-service"). */
  actorId: string;
  reservationId: string | null;
  createdAt: Date;
}

export type InventoryErrorCode =
  | "INVALID_QUANTITY"
  | "INSUFFICIENT_STOCK"
  | "STOCK_NOT_FOUND"
  | "STOCK_ALREADY_EXISTS"
  | "RESERVATION_NOT_FOUND"
  | "RESERVATION_NOT_ACTIVE"
  | "RESERVATION_EXPIRED";

export class InventoryError extends Error {
  constructor(
    readonly code: InventoryErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "InventoryError";
  }
}

export function assertValidQuantity(quantity: number, label = "Quantity"): void {
  if (!Number.isInteger(quantity) || quantity < 1) {
    throw new InventoryError("INVALID_QUANTITY", `${label} must be a positive integer`);
  }
}

export function assertValidThreshold(threshold: number): void {
  if (!Number.isInteger(threshold) || threshold < 0) {
    throw new InventoryError(
      "INVALID_QUANTITY",
      "Low-stock threshold must be a non-negative integer",
    );
  }
}

/** Reserve `quantity`: reserved += quantity. Fails if it would oversell. */
export function applyReserve(item: StockItem, quantity: number, now: Date): StockItem {
  assertValidQuantity(quantity);
  if (availableOf(item) < quantity) {
    throw new InventoryError(
      "INSUFFICIENT_STOCK",
      `Requested ${quantity} but only ${availableOf(item)} available`,
    );
  }
  return { ...item, reserved: item.reserved + quantity, updatedAt: now };
}

/** Release a hold: reserved -= quantity (stock becomes available again). */
export function applyRelease(item: StockItem, quantity: number, now: Date): StockItem {
  assertValidQuantity(quantity);
  if (item.reserved < quantity) {
    throw new InventoryError(
      "INSUFFICIENT_STOCK",
      "Cannot release more than is reserved (ledger inconsistency)",
    );
  }
  return { ...item, reserved: item.reserved - quantity, updatedAt: now };
}

/** Confirm a hold (order placed/shipped): onHand and reserved both drop. */
export function applyConfirm(item: StockItem, quantity: number, now: Date): StockItem {
  assertValidQuantity(quantity);
  if (item.reserved < quantity || item.onHand < quantity) {
    throw new InventoryError(
      "INSUFFICIENT_STOCK",
      "Cannot confirm more than is reserved/on hand (ledger inconsistency)",
    );
  }
  return {
    ...item,
    onHand: item.onHand - quantity,
    reserved: item.reserved - quantity,
    updatedAt: now,
  };
}

/**
 * Manual adjustment by a seller (stock count correction, damage, new
 * shipment as a positive delta). onHand may never drop below the
 * reserved amount - promised stock cannot be adjusted away.
 */
export function applyAdjust(item: StockItem, delta: number, now: Date): StockItem {
  if (!Number.isInteger(delta) || delta === 0) {
    throw new InventoryError("INVALID_QUANTITY", "Adjustment delta must be a non-zero integer");
  }
  const onHand = item.onHand + delta;
  if (onHand < 0 || onHand < item.reserved) {
    throw new InventoryError(
      "INSUFFICIENT_STOCK",
      `Adjustment would leave onHand=${onHand} below reserved=${item.reserved}`,
    );
  }
  return { ...item, onHand, updatedAt: now };
}

/** Customer return back into stock: onHand += quantity. */
export function applyReturn(item: StockItem, quantity: number, now: Date): StockItem {
  assertValidQuantity(quantity);
  return { ...item, onHand: item.onHand + quantity, updatedAt: now };
}
