import path from "node:path";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import {
  InventoryError,
  availableOf,
  type Reservation,
  type StockItem,
  type StockMovement,
  type StockMovementType,
} from "../domain/inventory.js";
import {
  ForbiddenError,
  type StoreMembershipClaim,
  type StoreRole,
} from "../rbac/permissions.js";
import type { InventoryService, SellerActor } from "../service/inventory-service.js";

// Real gRPC server for platform.v1.InventoryService
// (contracts/inventory.proto, vendored from master). Caller identity
// arrives as gRPC metadata set by the gateway / calling service:
//   x-user-id      signed-in user id
//   x-permissions  comma-separated permission names
//   x-store-ids    comma-separated store ids the caller belongs to
//   x-roles        comma-separated role names
// Seller operations (list/adjust/movements/low-stock) are store-scoped:
// the store must be in x-store-ids AND the caller must hold the matching
// inventory:* permission (admin/super_admin roles bypass store scope).
// Reserve/release/confirm are internal order-service calls: when a
// permission set is present it must contain inventory:reserve.

const PROTO_PATH = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../contracts/inventory.proto",
);

export function loadInventoryProto(): grpc.GrpcObject {
  const definition = protoLoader.loadSync(PROTO_PATH, {
    keepCase: false,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
  });
  return grpc.loadPackageDefinition(definition);
}

export interface CallerContext {
  userId: string | null;
  permissions: ReadonlySet<string>;
  storeIds: readonly string[];
  roles: ReadonlySet<string>;
  metadata: grpc.Metadata;
}

function metadataList(metadata: grpc.Metadata, key: string): string[] {
  const first = metadata.get(key)[0];
  if (typeof first !== "string") return [];
  return first
    .split(",")
    .map((v) => v.trim())
    .filter((v) => v.length > 0);
}

export function parseCaller(metadata: grpc.Metadata): CallerContext {
  return {
    userId: metadataList(metadata, "x-user-id")[0] ?? null,
    permissions: new Set(metadataList(metadata, "x-permissions")),
    storeIds: metadataList(metadata, "x-store-ids"),
    roles: new Set(metadataList(metadata, "x-roles")),
    metadata,
  };
}

export class GrpcStatusError extends Error {
  constructor(
    readonly code: grpc.status,
    message: string,
  ) {
    super(message);
    this.name = "GrpcStatusError";
  }
}

export function invalidArgument(message: string): GrpcStatusError {
  return new GrpcStatusError(grpc.status.INVALID_ARGUMENT, message);
}

/** Map domain errors to gRPC status codes; unknown errors stay opaque. */
export function mapError(err: unknown): GrpcStatusError {
  if (err instanceof GrpcStatusError) return err;
  if (err instanceof ForbiddenError) {
    return new GrpcStatusError(grpc.status.PERMISSION_DENIED, err.message);
  }
  if (err instanceof InventoryError) {
    switch (err.code) {
      case "STOCK_NOT_FOUND":
      case "RESERVATION_NOT_FOUND":
        return new GrpcStatusError(grpc.status.NOT_FOUND, err.message);
      case "INVALID_QUANTITY":
        return new GrpcStatusError(grpc.status.INVALID_ARGUMENT, err.message);
      case "INSUFFICIENT_STOCK":
      case "STOCK_ALREADY_EXISTS":
      case "RESERVATION_NOT_ACTIVE":
      case "RESERVATION_EXPIRED":
        return new GrpcStatusError(grpc.status.FAILED_PRECONDITION, err.message);
    }
  }
  console.error("inventory-service gRPC handler failed", err);
  return new GrpcStatusError(grpc.status.INTERNAL, "Internal error");
}

type Handler<Req, Res> = (request: Req, caller: CallerContext) => Promise<Res>;

function wrap<Req, Res>(handler: Handler<Req, Res>): grpc.handleUnaryCall<Req, Res> {
  return (call, callback) => {
    handler(call.request, parseCaller(call.metadata)).then(
      (response) => callback(null, response),
      (err: unknown) => {
        const mapped = mapError(err);
        callback({ code: mapped.code, message: mapped.message });
      },
    );
  };
}

// --- Authorization helpers ---

function isPlatformAdmin(caller: CallerContext): boolean {
  return caller.roles.has("admin") || caller.roles.has("super_admin");
}

/**
 * Build the SellerActor the service layer scope-checks. Metadata carries
 * store ids + permissions (not per-store roles), so membership role is
 * derived: inventory:adjust holders act as manager, read-only as staff.
 * Platform admins get an owner membership for the requested store.
 */
function sellerActor(caller: CallerContext, storeId: string): SellerActor {
  const role: StoreRole = caller.permissions.has("inventory:adjust")
    ? "manager"
    : "staff";
  const memberships: StoreMembershipClaim[] = caller.storeIds.map((id) => ({
    storeId: id,
    role,
  }));
  if (isPlatformAdmin(caller) && !caller.storeIds.includes(storeId)) {
    memberships.push({ storeId, role: "owner" });
  }
  return { actorId: caller.userId ?? "unknown", memberships };
}

function assertSellerPermission(
  caller: CallerContext,
  permission: "inventory:read" | "inventory:adjust",
): void {
  if (isPlatformAdmin(caller)) return;
  if (!caller.permissions.has(permission)) {
    throw new ForbiddenError(`Missing permission '${permission}'`);
  }
}

/** Internal reserve/release/confirm calls (order-service). */
function assertInternalCaller(caller: CallerContext): void {
  if (isPlatformAdmin(caller)) return;
  // No permission set = trusted service-to-service call on the private
  // network. A user permission set must explicitly hold inventory:reserve.
  if (caller.permissions.size > 0 && !caller.permissions.has("inventory:reserve")) {
    throw new ForbiddenError("Missing permission 'inventory:reserve'");
  }
}

// --- Proto <-> domain mapping ---

const unixSeconds = (date: Date): string => String(Math.floor(date.getTime() / 1000));

function stockLevelToProto(item: StockItem): Record<string, unknown> {
  return {
    storeId: item.storeId,
    productId: item.productId,
    variantId: item.variantId ?? "",
    sku: "", // SKUs live in product-service; not stored here.
    quantityOnHand: item.onHand,
    quantityReserved: item.reserved,
    quantityAvailable: availableOf(item),
    lowStockThreshold: item.lowStockThreshold,
    updatedAt: unixSeconds(item.updatedAt),
  };
}

const RESERVATION_STATUS: Record<Reservation["status"], string> = {
  active: "RESERVATION_STATUS_ACTIVE",
  confirmed: "RESERVATION_STATUS_CONFIRMED",
  released: "RESERVATION_STATUS_RELEASED",
  expired: "RESERVATION_STATUS_EXPIRED",
};

function reservationToProto(r: Reservation): Record<string, unknown> {
  return {
    reservationId: r.id,
    orderId: r.orderId ?? "",
    storeId: r.storeId,
    productId: r.productId,
    variantId: r.variantId ?? "",
    quantity: r.quantity,
    status: RESERVATION_STATUS[r.status],
    expiresAt: unixSeconds(r.expiresAt),
    createdAt: unixSeconds(r.createdAt),
    updatedAt: unixSeconds(r.updatedAt),
  };
}

const MOVEMENT_TYPE: Record<StockMovementType, string> = {
  adjust: "STOCK_MOVEMENT_TYPE_ADJUSTMENT",
  reserve: "STOCK_MOVEMENT_TYPE_RESERVED",
  release: "STOCK_MOVEMENT_TYPE_RELEASED",
  confirm: "STOCK_MOVEMENT_TYPE_SOLD",
  return: "STOCK_MOVEMENT_TYPE_RETURNED",
};

const PROTO_MOVEMENT_TYPE: Record<string, StockMovementType> = {
  STOCK_MOVEMENT_TYPE_ADJUSTMENT: "adjust",
  STOCK_MOVEMENT_TYPE_RESERVED: "reserve",
  STOCK_MOVEMENT_TYPE_RELEASED: "release",
  STOCK_MOVEMENT_TYPE_SOLD: "confirm",
  STOCK_MOVEMENT_TYPE_RETURNED: "return",
};

const ADJUST_REASONS: Record<string, string> = {
  STOCK_ADJUST_REASON_RESTOCK: "restock",
  STOCK_ADJUST_REASON_DAMAGED: "damaged",
  STOCK_ADJUST_REASON_LOST: "lost",
  STOCK_ADJUST_REASON_CORRECTION: "correction",
  STOCK_ADJUST_REASON_RETURNED: "returned",
  STOCK_ADJUST_REASON_OTHER: "other",
};

const REASON_TO_PROTO: Record<string, string> = Object.fromEntries(
  Object.entries(ADJUST_REASONS).map(([proto, domain]) => [domain, proto]),
);

function movementToProto(m: StockMovement): Record<string, unknown> {
  // Manual-adjust notes are stored as "<reason>: <note>" in the ledger.
  const [reasonKey, ...noteParts] = m.reason.split(": ");
  return {
    movementId: m.id,
    storeId: m.storeId,
    productId: m.productId,
    variantId: m.variantId ?? "",
    type: MOVEMENT_TYPE[m.type],
    quantityDelta: m.onHandAfter - m.onHandBefore,
    quantityAfter: m.onHandAfter,
    reason: REASON_TO_PROTO[reasonKey ?? ""] ?? "STOCK_ADJUST_REASON_UNSPECIFIED",
    note: noteParts.join(": "),
    referenceId: m.reservationId ?? "",
    actorUserId: m.actorId,
    createdAt: unixSeconds(m.createdAt),
  };
}

interface ProtoPagination {
  page?: number;
  pageSize?: number;
}

function pagination(req: ProtoPagination | undefined): {
  page: number;
  pageSize: number;
  offset: number;
} {
  const page = Math.max(1, Math.floor(req?.page ?? 1) || 1);
  const pageSize = Math.min(100, Math.max(1, Math.floor(req?.pageSize ?? 10) || 10));
  return { page, pageSize, offset: (page - 1) * pageSize };
}

function paginationResponse(page: number, pageSize: number, total: number) {
  return {
    page,
    pageSize,
    totalItems: String(total),
    totalPages: total === 0 ? 0 : Math.ceil(total / pageSize),
  };
}

function requireStoreId(storeId: string | undefined): string {
  const value = storeId?.trim();
  if (!value) throw invalidArgument("store_id is required");
  return value;
}

function stockKey(req: { storeId?: string; productId?: string; variantId?: string }) {
  const storeId = requireStoreId(req.storeId);
  const productId = req.productId?.trim();
  if (!productId) throw invalidArgument("product_id is required");
  return {
    storeId,
    productId,
    variantId: req.variantId?.trim() ? req.variantId.trim() : null,
  };
}

const RELEASE_REASONS = new Set(["expired", "order_cancelled", "manual", "payment_failed"]);

export function createInventoryGrpcServer(service: InventoryService): grpc.Server {
  const proto = loadInventoryProto() as unknown as {
    platform: { v1: { InventoryService: grpc.ServiceClientConstructor } };
  };
  const server = new grpc.Server();

  const implementation: grpc.UntypedServiceImplementation = {
    getStock: wrap(
      async (req: { storeId?: string; productId?: string; variantId?: string }) => {
        // Availability read for gateway/order-service; not seller-scoped
        // (existing service getAvailability semantics).
        const item = await service.getStockItem(stockKey(req));
        if (!item) {
          throw new GrpcStatusError(grpc.status.NOT_FOUND, "No stock record for this item");
        }
        return stockLevelToProto(item);
      },
    ),

    listStock: wrap(
      async (
        req: {
          pagination?: ProtoPagination;
          storeId?: string;
          search?: string;
          onlyLowStock?: boolean;
        },
        caller,
      ) => {
        const storeId = requireStoreId(req.storeId);
        assertSellerPermission(caller, "inventory:read");
        const { page, pageSize, offset } = pagination(req.pagination);
        const { items, total } = await service.listStockPage(
          sellerActor(caller, storeId),
          storeId,
          pageSize,
          offset,
          { search: req.search?.trim() || undefined, onlyLowStock: req.onlyLowStock },
        );
        return {
          items: items.map(stockLevelToProto),
          pagination: paginationResponse(page, pageSize, total),
        };
      },
    ),

    adjustStock: wrap(
      async (
        req: {
          actorUserId?: string;
          storeId?: string;
          productId?: string;
          variantId?: string;
          quantityDelta?: number;
          reason?: string;
          note?: string;
          lowStockThreshold?: number;
        },
        caller,
      ) => {
        const key = stockKey(req);
        assertSellerPermission(caller, "inventory:adjust");
        const actor = sellerActor(caller, key.storeId);
        if (req.actorUserId && caller.userId && req.actorUserId !== caller.userId) {
          throw new ForbiddenError("actor_user_id does not match caller identity");
        }
        const delta = req.quantityDelta ?? 0;
        if (!Number.isInteger(delta) || delta === 0) {
          throw invalidArgument("quantity_delta must be a non-zero integer");
        }
        const reason = ADJUST_REASONS[req.reason ?? ""];
        if (!reason) throw invalidArgument("reason is required");
        const note = req.note?.trim() ?? "";
        if (reason === "other" && !note) {
          throw invalidArgument("note is required when reason is OTHER");
        }
        const ledgerReason = note ? `${reason}: ${note}` : reason;
        const threshold = req.lowStockThreshold ?? 0;
        if (!Number.isInteger(threshold) || threshold < 0) {
          throw invalidArgument("low_stock_threshold must be a non-negative integer");
        }
        let item: StockItem;
        try {
          item = (await service.adjustStock(actor, { ...key, delta, reason: ledgerReason }))
            .item;
        } catch (err) {
          // No CreateStock rpc exists, so a positive first adjustment
          // creates the stock record (initial stock); a negative one
          // against a missing record is NOT_FOUND.
          if (err instanceof InventoryError && err.code === "STOCK_NOT_FOUND" && delta > 0) {
            item = await service.createStockItem(actor, {
              ...key,
              onHand: delta,
              lowStockThreshold: threshold > 0 ? threshold : undefined,
            });
            return stockLevelToProto(item);
          }
          throw err;
        }
        if (threshold > 0 && threshold !== item.lowStockThreshold) {
          item = await service.setLowStockThreshold(actor, key, threshold);
        }
        return stockLevelToProto(item);
      },
    ),

    reserveStock: wrap(
      async (
        req: {
          orderId?: string;
          items?: Array<{
            storeId?: string;
            productId?: string;
            variantId?: string;
            quantity?: number;
          }>;
          ttlSeconds?: number;
          idempotencyKey?: string;
        },
        caller,
      ) => {
        assertInternalCaller(caller);
        const orderId = req.orderId?.trim();
        if (!orderId) throw invalidArgument("order_id is required");
        if (!req.items || req.items.length === 0) {
          throw invalidArgument("items must not be empty");
        }
        const ttlSeconds = req.ttlSeconds ?? 0;
        if (!Number.isInteger(ttlSeconds) || ttlSeconds < 0 || ttlSeconds > 24 * 60 * 60) {
          throw invalidArgument("ttl_seconds must be between 0 and 86400");
        }
        const items = req.items.map((item) => ({
          ...stockKey(item),
          quantity: item.quantity ?? 0,
        }));
        const { reservations } = await service.reserveMany({
          orderId,
          items,
          ttlMs: ttlSeconds > 0 ? ttlSeconds * 1000 : undefined,
          idempotencyKey: req.idempotencyKey?.trim() || null,
        });
        return { reservations: reservations.map(reservationToProto) };
      },
    ),

    releaseReservation: wrap(
      async (
        req: { reservationId?: string; orderId?: string; reason?: string },
        caller,
      ) => {
        assertInternalCaller(caller);
        const reservationId = req.reservationId?.trim();
        const orderId = req.orderId?.trim();
        if (!reservationId && !orderId) {
          throw invalidArgument("reservation_id or order_id is required");
        }
        const reason =
          req.reason && RELEASE_REASONS.has(req.reason) ? req.reason : "manual";
        if (reservationId) {
          // Single-reservation release keeps domain semantics: unknown ->
          // NOT_FOUND, already released/confirmed -> FAILED_PRECONDITION.
          await service.releaseReservation(reservationId, reason);
        } else {
          // By-order release is idempotent (order cancellation path).
          await service.releaseReservationsByOrder(orderId!, reason);
        }
        return {};
      },
    ),

    confirmReservation: wrap(
      async (req: { reservationId?: string; orderId?: string }, caller) => {
        assertInternalCaller(caller);
        const reservationId = req.reservationId?.trim();
        const orderId = req.orderId?.trim();
        if (!reservationId && !orderId) {
          throw invalidArgument("reservation_id or order_id is required");
        }
        if (reservationId) {
          await service.confirmReservation(reservationId);
        } else {
          await service.confirmReservationsByOrder(orderId!);
        }
        return {};
      },
    ),

    listStockMovements: wrap(
      async (
        req: {
          pagination?: ProtoPagination;
          storeId?: string;
          productId?: string;
          variantId?: string;
          type?: string;
        },
        caller,
      ) => {
        const storeId = requireStoreId(req.storeId);
        assertSellerPermission(caller, "inventory:read");
        const { page, pageSize, offset } = pagination(req.pagination);
        const { movements, total } = await service.listMovementsPage(
          sellerActor(caller, storeId),
          {
            storeId,
            productId: req.productId?.trim() || undefined,
            variantId: req.variantId?.trim() ? req.variantId.trim() : undefined,
            type: req.type ? PROTO_MOVEMENT_TYPE[req.type] : undefined,
            limit: pageSize,
            offset,
          },
        );
        return {
          movements: movements.map(movementToProto),
          pagination: paginationResponse(page, pageSize, total),
        };
      },
    ),

    listLowStock: wrap(
      async (
        req: { pagination?: ProtoPagination; storeId?: string },
        caller,
      ) => {
        const storeId = requireStoreId(req.storeId);
        assertSellerPermission(caller, "inventory:read");
        const { page, pageSize, offset } = pagination(req.pagination);
        const { items, total } = await service.listLowStockPage(
          sellerActor(caller, storeId),
          storeId,
          pageSize,
          offset,
        );
        return {
          items: items.map(stockLevelToProto),
          pagination: paginationResponse(page, pageSize, total),
        };
      },
    ),
  };

  server.addService(proto.platform.v1.InventoryService.service, implementation);
  return server;
}

export interface RunningGrpcServer {
  server: grpc.Server;
  port: number;
  close(): Promise<void>;
}

export function startInventoryGrpcServer(
  service: InventoryService,
  port: number,
): Promise<RunningGrpcServer> {
  const server = createInventoryGrpcServer(service);
  return new Promise((resolve, reject) => {
    server.bindAsync(
      `0.0.0.0:${port}`,
      grpc.ServerCredentials.createInsecure(),
      (err, boundPort) => {
        if (err) {
          reject(err);
          return;
        }
        resolve({
          server,
          port: boundPort,
          close: () =>
            new Promise<void>((done) => {
              server.tryShutdown(() => done());
            }),
        });
      },
    );
  });
}

/** Client constructor for tests / smoke checks against a running server. */
export function createInventoryClient(
  address: string,
): grpc.Client & Record<string, Function> {
  const proto = loadInventoryProto() as unknown as {
    platform: { v1: { InventoryService: grpc.ServiceClientConstructor } };
  };
  return new proto.platform.v1.InventoryService(
    address,
    grpc.credentials.createInsecure(),
  ) as grpc.Client & Record<string, Function>;
}
