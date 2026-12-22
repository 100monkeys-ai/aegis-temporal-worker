import { describe, expect, it } from "vitest";
import {
  advertiseNodeTaskQueue,
  advertisedNodeTaskQueue,
  nodeTaskQueue,
} from "./placement.js";

// AEGIS ADR-174 D6: the queue only one node's worker polls, so the run's later
// states that use an image kept on that node's store run there.
describe("nodeTaskQueue", () => {
  it("is the run's queue at the node's id", () => {
    expect(
      nodeTaskQueue("aegis-agents", "11111111-2222-4333-8444-555555555555"),
    ).toBe("aegis-agents@11111111-2222-4333-8444-555555555555");
  });

  it.each([[undefined], [""], ["  "]])(
    "is none when the node is named by %j, as an unset variable renders",
    (node) => {
      expect(nodeTaskQueue("aegis-agents", node)).toBeUndefined();
    },
  );
});

describe("the advertised node queue", () => {
  it("is none until the worker polls one, and then that one", () => {
    expect(advertisedNodeTaskQueue()).toBeUndefined();
    advertiseNodeTaskQueue("aegis-agents@node-1");
    expect(advertisedNodeTaskQueue()).toBe("aegis-agents@node-1");
    advertiseNodeTaskQueue(undefined);
    expect(advertisedNodeTaskQueue()).toBeUndefined();
  });
});
