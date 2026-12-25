import { expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  on: vi.fn(),
  logger: { info: vi.fn(), error: vi.fn(), warn: vi.fn(), debug: vi.fn() },
}));

vi.mock("pg", () => ({
  default: {
    Pool: vi.fn().mockImplementation(function MockPool() {
      return { on: mocks.on };
    }),
  },
}));
vi.mock("./config.js", () => ({
  config: { database: { url: "postgresql://user@db.test/aegis" } },
}));
vi.mock("./logger.js", () => ({ logger: mocks.logger }));

it("logs a pool error by its message and code", async () => {
  const { Database } = await import("./database.js");
  mocks.on.mockClear();
  new Database();
  const listener = mocks.on.mock.calls.find(
    ([event]) => event === "error",
  )?.[1] as (err: Error) => void;

  // The driver sets the connection's client on the error.
  listener(
    Object.assign(new Error("Connection terminated unexpectedly"), {
      code: "ECONNRESET",
      client: { host: "db.test" },
    }),
  );

  expect(mocks.logger.error.mock.calls).toEqual([
    [
      { message: "Connection terminated unexpectedly", code: "ECONNRESET" },
      "Unexpected database error",
    ],
  ]);
});
