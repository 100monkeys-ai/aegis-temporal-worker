/**
 * The worker's half of the `ExecutionEvents` contract, held to the vendored
 * `aegis-proto`: every event kind the service declares is one the worker
 * sends, and nothing here names the HTTP route it replaced.
 */

import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as protoLoader from "@grpc/proto-loader";
import { describe, expect, it, vi } from "vitest";

vi.mock("../logger.js", () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

import { PROTO_LOADER_OPTIONS, PROTO_PATH } from "../grpc/proto-options.js";
import { publishRequest } from "./event-activities.js";

const service = protoLoader.loadSync(
  path.join(path.dirname(PROTO_PATH), "aegis_execution_events.proto"),
  PROTO_LOADER_OPTIONS,
)["aegis.execution_events.v1.ExecutionEvents"] as protoLoader.ServiceDefinition;

interface Field {
  name: string;
  type: string;
}

/** The event kinds: the only fields of the request that are messages. */
const kinds = (
  service.Publish.requestType.type as unknown as { field: Field[] }
).field
  .filter((field) => field.type === "TYPE_MESSAGE")
  .map((field) => field.name);

/** `workflow_state_entered` as the workflow names it. */
function eventType(kind: string): string {
  return kind
    .split("_")
    .map((word) => word[0].toUpperCase() + word.slice(1))
    .join("");
}

describe("the ExecutionEvents contract", () => {
  it("declares the kinds this test reads", () => {
    expect(kinds).toContain("workflow_state_entered");
    expect(kinds).toContain("human_input_requested");
  });

  it.each(kinds)("the worker sends %s", (kind) => {
    const sent = service.Publish.requestDeserialize(
      service.Publish.requestSerialize(
        publishRequest({
          event_type: eventType(kind),
          execution_id: "f6e31891-0000-4000-8000-000000000000",
          tenant_id: "tenant-acme",
          temporal_sequence_number: 3,
          timestamp: "2026-12-20T10:00:00.000Z",
        }),
      ),
    ) as { event?: string };
    expect(sent.event).toBe(kind);
  });
});

describe("the HTTP event route", () => {
  it("is named nowhere in the worker's code or documents", () => {
    const here = fileURLToPath(import.meta.url);
    const root = path.resolve(path.dirname(here), "../..");
    const code = readdirSync(path.join(root, "src"), { recursive: true })
      .map((file) => path.join("src", String(file)))
      .filter((file) => file.endsWith(".ts"))
      .filter((file) => path.join(root, file) !== here);
    const naming = [...code, "README.md", "CONTRIBUTING.md"].filter((file) =>
      readFileSync(path.join(root, file), "utf8").includes("temporal-events"),
    );
    expect(naming).toEqual([]);
  });
});
