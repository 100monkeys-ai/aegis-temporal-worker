import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("@temporalio/worker", () => ({
  NativeConnection: { connect: vi.fn() },
}));

vi.mock("./logger.js", () => ({
  logger: { info: vi.fn(), error: vi.fn(), warn: vi.fn(), debug: vi.fn() },
}));

vi.mock("node:fs/promises", () => ({
  readFile: vi.fn(async (file: string) => Buffer.from(`contents of ${file}`)),
}));

import { NativeConnection, type Worker } from "@temporalio/worker";
import type { PlatformIdentity } from "./platform/client.js";
import { RENEW_RETRY_MS, TemporalConnection } from "./temporal-connection.js";

const ADDRESS = "temporal:7243";
const TLS = { caCertPath: "/tls/ca.crt", serverName: "frontend.temporal" };

/** The worker's certificate, which `renew` replaces. */
function identity(first: string) {
  let certificatePem = first;
  const listeners: Array<() => void> = [];
  const value = {
    current: () => ({ certificatePem, keyPem: `key of ${certificatePem}` }),
    onChange: (listener: () => void) => listeners.push(listener),
  } as unknown as PlatformIdentity;
  const renew = (next: string) => {
    certificatePem = next;
    for (const listener of listeners) listener();
  };
  return { value, renew };
}

const connect = vi.mocked(NativeConnection.connect);

/** A connection of its own for each call, and whether it was closed. */
const opened: Array<{ close: ReturnType<typeof vi.fn> }> = [];

const workerOn = (connection: unknown) => ({ connection }) as unknown as Worker;

describe("TemporalConnection", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    opened.length = 0;
    connect.mockReset();
    connect.mockImplementation(async () => {
      const connection = { close: vi.fn(async () => {}) };
      opened.push(connection);
      return connection as unknown as NativeConnection;
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("dials the address alone without the setting", async () => {
    await new TemporalConnection(ADDRESS).open();

    expect(connect).toHaveBeenCalledWith({ address: ADDRESS });
  });

  it("shows the worker's platform certificate and trusts the named CA alone", async () => {
    await new TemporalConnection(ADDRESS, TLS, identity("one").value).open();

    expect(connect).toHaveBeenCalledWith({
      address: ADDRESS,
      tls: {
        serverRootCACertificate: Buffer.from("contents of /tls/ca.crt"),
        serverNameOverride: "frontend.temporal",
        clientCertPair: {
          crt: Buffer.from("one"),
          key: Buffer.from("key of one"),
        },
      },
    });
  });

  it("does not dial in the clear when the setting is there and no certificate is", () => {
    expect(() => new TemporalConnection(ADDRESS, TLS)).toThrow(
      "TEMPORAL_TLS_CA_CERT",
    );
    expect(connect).not.toHaveBeenCalled();
  });

  it("moves every worker to a new connection when the certificate changes, then closes the old one", async () => {
    const { value, renew } = identity("one");
    const temporal = new TemporalConnection(ADDRESS, TLS, value);
    const first = await temporal.open();
    const workers = [workerOn(first), workerOn(first)];
    temporal.follow(workers);

    renew("two");
    await vi.advanceTimersByTimeAsync(0);

    expect(opened).toHaveLength(2);
    for (const worker of workers) expect(worker.connection).toBe(opened[1]);
    expect(opened[0].close).toHaveBeenCalledTimes(1);
    expect(opened[1].close).not.toHaveBeenCalled();
  });

  it("keeps the old connection while a new one cannot be opened, and tries again", async () => {
    const { value, renew } = identity("one");
    const temporal = new TemporalConnection(ADDRESS, TLS, value);
    const first = await temporal.open();
    const worker = workerOn(first);
    temporal.follow([worker]);

    connect.mockRejectedValueOnce(new Error("connection refused"));
    renew("two");
    await vi.advanceTimersByTimeAsync(0);
    expect(worker.connection).toBe(first);
    expect(opened[0].close).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(RENEW_RETRY_MS);
    expect(worker.connection).toBe(opened[1]);
    expect(opened[0].close).toHaveBeenCalledTimes(1);
  });

  it("opens no new connection while it has no workers, and gives the next ones one that shows the new certificate", async () => {
    const { value, renew } = identity("one");
    const temporal = new TemporalConnection(ADDRESS, TLS, value);
    const first = await temporal.open();
    expect(await temporal.open()).toBe(first);
    temporal.follow([workerOn(first)]);
    temporal.follow([]);

    renew("two");
    await vi.advanceTimersByTimeAsync(0);
    expect(opened).toHaveLength(1);

    expect(await temporal.open()).toBe(opened[1]);
    expect(opened[0].close).toHaveBeenCalledTimes(1);
  });

  it("keeps the open connection for the next workers when those it renewed for have ended", async () => {
    const { value, renew } = identity("one");
    const temporal = new TemporalConnection(ADDRESS, TLS, value);
    const first = await temporal.open();
    const worker = workerOn(first);
    temporal.follow([worker]);

    let answer: (connection: NativeConnection) => void = () => {};
    connect.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          answer = resolve;
        }),
    );
    const late = { close: vi.fn(async () => {}) };
    renew("two");
    await vi.advanceTimersByTimeAsync(0);
    temporal.follow([]);
    answer(late as unknown as NativeConnection);
    await vi.advanceTimersByTimeAsync(0);

    expect(late.close).toHaveBeenCalledTimes(1);
    expect(worker.connection).toBe(first);
    expect(opened[0].close).not.toHaveBeenCalled();
  });

  it("notices a certificate that changed between the connection and its workers", async () => {
    const { value, renew } = identity("one");
    const temporal = new TemporalConnection(ADDRESS, TLS, value);
    const worker = workerOn(await temporal.open());
    renew("two");

    temporal.follow([worker]);
    await vi.advanceTimersByTimeAsync(0);

    expect(worker.connection).toBe(opened[1]);
  });
});
