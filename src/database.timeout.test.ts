import { createServer, type Server, type Socket } from "node:net";
import type { AddressInfo } from "node:net";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/**
 * zaru ITEM-1793: a query on a connection that has gone dead ends within a
 * bound. The real pg driver runs against a server that signs the client in
 * and then never answers a query.
 */

/** PostgreSQL's AuthenticationOk, then ReadyForQuery (idle). */
const SIGNED_IN = Buffer.from([
  0x52, 0, 0, 0, 8, 0, 0, 0, 0, 0x5a, 0, 0, 0, 5, 0x49,
]);

describe("Database query timeout", () => {
  let server: Server;
  let sockets: Socket[];

  beforeEach(async () => {
    sockets = [];
    server = createServer((socket) => {
      sockets.push(socket);
      socket.on("error", () => {});
      socket.once("data", () => socket.write(SIGNED_IN));
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );
    const { port } = server.address() as AddressInfo;
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", `postgresql://aegis:aegis@127.0.0.1:${port}/a`);
  });

  afterEach(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
    vi.unstubAllEnvs();
  });

  it("rejects a query nobody answers and never reuses its connection", async () => {
    const { Database } = await import("./database.js");
    const database = new Database({ queryTimeoutMs: 100 });

    await expect(database.getWorkflowDefinition("wf-1")).rejects.toThrow(
      /timeout/i,
    );
    expect(sockets).toHaveLength(1);

    await expect(database.getWorkflowDefinition("wf-1")).rejects.toThrow(
      /timeout/i,
    );
    expect(sockets).toHaveLength(2);
  });

  it("keeps no connection of a start that failed", async () => {
    const { Database } = await import("./database.js");
    const database = new Database({ queryTimeoutMs: 100 });

    await expect(database.connect()).rejects.toThrow(/timeout/i);
    expect(sockets).toHaveLength(1);
    await vi.waitFor(() => expect(sockets[0].destroyed).toBe(true));
  });

  it("gives up before aegis-core stops waiting for a registration", async () => {
    const { CONNECTION_TIMEOUT_MS, QUERY_TIMEOUT_MS } =
      await import("./database.js");

    // aegis-core waits 30 s for POST /register-workflow.
    expect(CONNECTION_TIMEOUT_MS + QUERY_TIMEOUT_MS).toBeLessThan(30_000);
  });
});
