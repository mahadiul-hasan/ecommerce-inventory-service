import { createServer } from "node:http";
import { loadConfig } from "./config.js";
import { createPool } from "./db/pool.js";
import { InMemoryInventoryStore, type InventoryStore } from "./repository/inventory-store.js";
import { PostgresInventoryRepository } from "./repository/postgres-inventory-repository.js";
import { InventoryService } from "./service/inventory-service.js";

// inventory-service - Phase 2.
// Transport plan: gRPC server (contracts from the master repo) for
// service-to-service calls + events via the outbox. The HTTP server here
// exists only for health/readiness probes; business traffic never arrives
// over public HTTP (frontend talks GraphQL to the API Gateway only).
// gRPC surface (planned): GetAvailability, ReserveStock, ReleaseStock,
// ConfirmStock, AdjustStock, ListStoreStock, ListLowStock, ListMovements.
// Storage: DATABASE_URL -> Postgres, else in-memory (standalone dev boot;
// see src/config.ts).
const config = loadConfig("inventory-service", 8087, 50057);

const store: InventoryStore =
  config.storageMode === "postgres"
    ? new PostgresInventoryRepository(createPool(config.databaseUrl!))
    : new InMemoryInventoryStore();

const inventoryService = new InventoryService(store, {
  reservationTtlMs: config.reservationTtlMs,
  defaultLowStockThreshold: config.defaultLowStockThreshold,
});

// Periodic sweep: reservations past their TTL auto-release their hold.
const expireTimer = setInterval(() => {
  void inventoryService.expireReservations().catch((err: unknown) => {
    console.error("reservation expiry sweep failed", err);
  });
}, 60 * 1000);
expireTimer.unref();

const server = createServer(async (req, res) => {
  const send = (status: number, body: unknown) => {
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(body));
  };

  if (req.url === "/healthz" || req.url === "/health") {
    // Liveness: process is up. Deliberately does not touch storage.
    return send(200, { status: "ok", service: config.serviceName });
  }
  if (req.url === "/readyz") {
    try {
      await store.ping();
      return send(200, {
        status: "ready",
        service: config.serviceName,
        storage: config.storageMode,
      });
    } catch {
      return send(503, { status: "not-ready", service: config.serviceName });
    }
  }
  return send(404, { error: "not found" });
});

server.listen(config.port, () => {
  console.log(
    `${config.serviceName} listening on :${config.port} (health: /healthz, ` +
      `gRPC planned on :${config.grpcPort}, storage: ${config.storageMode})`,
  );
});

// TODO(phase-2): start the gRPC server here once the .proto contracts land
// in the master repo, and start the outbox relay worker (see src/events).

for (const signal of ["SIGTERM", "SIGINT"] as const) {
  process.on(signal, () => {
    clearInterval(expireTimer);
    server.close(() => void store.close().then(() => process.exit(0)));
  });
}
