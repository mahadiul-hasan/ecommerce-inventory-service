import { createServer } from "node:http";
import { loadConfig } from "./config.js";
import { createPool } from "./db/pool.js";
import { InMemoryInventoryStore, type InventoryStore } from "./repository/inventory-store.js";
import { PostgresInventoryRepository } from "./repository/postgres-inventory-repository.js";
import { InventoryService } from "./service/inventory-service.js";
import { createEventPublisher, OutboxRelay } from "./events/publisher.js";
import type { DomainEvent } from "./events/outbox.js";
import { startOrderEventsConsumer, type RunningConsumer } from "./events/consumer.js";
import { startInventoryGrpcServer, type RunningGrpcServer } from "./grpc/server.js";

// inventory-service - Phase 2.
// Transport: gRPC server (platform.v1.InventoryService,
// contracts/inventory.proto) for service-to-service calls + domain
// events to RabbitMQ (platform.events). The HTTP server here exists only
// for health/readiness probes; business traffic never arrives over
// public HTTP (frontend talks GraphQL to the API Gateway only).
// Storage: DATABASE_URL -> Postgres, else in-memory (standalone dev boot;
// see src/config.ts).
const config = loadConfig("inventory-service", 8087, 50057);

const publisher = createEventPublisher({
  producer: config.serviceName,
  rabbitmqUrl: config.rabbitmqUrl,
});
// Postgres mode publishes via the transactional outbox + relay; in-memory
// mode publishes directly through the same publisher interface.
const onEvent = (event: DomainEvent): void => {
  void publisher.publishDomainEvent(event).catch((err: unknown) => {
    console.error(`failed to publish ${event.type}`, err);
  });
};

const pool = config.storageMode === "postgres" ? createPool(config.databaseUrl!) : null;
const store: InventoryStore = pool
  ? new PostgresInventoryRepository(pool)
  : new InMemoryInventoryStore(onEvent);

const outboxRelay = pool
  ? new OutboxRelay(pool, publisher, config.outboxPollMs)
  : null;
outboxRelay?.start();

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
      `storage: ${config.storageMode}, events: ${config.rabbitmqUrl ? "rabbitmq" : "noop"})`,
  );
});

let grpcServer: RunningGrpcServer | null = null;
startInventoryGrpcServer(inventoryService, config.grpcPort)
  .then((running) => {
    grpcServer = running;
    console.log(`${config.serviceName} gRPC listening on 0.0.0.0:${running.port}`);
  })
  .catch((err: unknown) => {
    console.error("failed to start gRPC server", err);
    process.exit(1);
  });

// Order-cancellation consumer: only when a broker is configured. A broker
// outage must not take the service down; log and keep serving (the queue
// is durable, so events wait in RabbitMQ once it is back and the service
// restarts; reconnect/backoff is a known gap).
let orderEventsConsumer: RunningConsumer | null = null;
if (config.rabbitmqUrl) {
  startOrderEventsConsumer(config.rabbitmqUrl, inventoryService)
    .then((running) => {
      orderEventsConsumer = running;
    })
    .catch((err: unknown) => {
      console.error("failed to start order-events consumer", err);
    });
}

for (const signal of ["SIGTERM", "SIGINT"] as const) {
  process.on(signal, () => {
    clearInterval(expireTimer);
    outboxRelay?.stop();
    void (async () => {
      await orderEventsConsumer?.close().catch(() => undefined);
      await grpcServer?.close().catch(() => undefined);
      await publisher.close().catch(() => undefined);
      server.close(() => void store.close().then(() => process.exit(0)));
    })();
  });
}
