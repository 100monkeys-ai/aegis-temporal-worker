import { describe, expect, it } from "vitest";
import { MAX_CHECKS, misfit } from "./output-schema.js";

describe("what of a workflow's output does not fit its schema", () => {
  const report = {
    type: "object",
    properties: {
      summary: { type: "string", description: "What was done" },
      passed: { type: "integer" },
      ratio: { type: "number" },
      ok: { type: "boolean" },
      level: { type: "string", enum: ["low", "high"] },
      files: {
        type: "array",
        items: {
          type: "object",
          properties: { path: { type: "string" } },
          required: ["path"],
        },
      },
    },
    required: ["summary"],
  };

  it("is nothing for an output that fits", () => {
    expect(
      misfit(report, {
        summary: "done",
        passed: 3,
        ratio: 0.5,
        ok: false,
        level: "low",
        files: [{ path: "a" }, { path: "b" }],
        beside: "is allowed",
      }),
    ).toBeUndefined();
  });

  it.each([
    [{}, 'the output has no "summary", which is required'],
    [[], "the output is not of type object"],
    [null, "the output is not of type object"],
    [{ summary: 1 }, "/summary is not of type string"],
    [{ summary: "", passed: 1.5 }, "/passed is not of type integer"],
    [{ summary: "", passed: NaN }, "/passed is not of type integer"],
    [{ summary: "", ratio: NaN }, "/ratio is not of type number"],
    [{ summary: "", ok: "true" }, "/ok is not of type boolean"],
    [
      { summary: "", level: "secret" },
      "/level is none of the values its enum names",
    ],
    [{ summary: "", files: {} }, "/files is not of type array"],
    [
      { summary: "", files: [{ path: "a" }, {}] },
      '/files/1 has no "path", which is required',
    ],
  ])("names the place in %j", (value, sentence) => {
    expect(misfit(report, value)).toBe(sentence);
  });

  it("takes no required property from an object's prototype", () => {
    expect(misfit({ required: ["constructor"] }, {})).toContain("constructor");
  });

  it("refuses an undeclared property where the schema is closed, and does not name it", () => {
    const closed = {
      properties: { a: {} },
      additionalProperties: false,
    };
    expect(misfit(closed, { a: 1 })).toBeUndefined();
    expect(misfit(closed, { a: 1, secret: 2 })).toBe(
      "the output has a property its schema does not declare",
    );
  });

  it("holds an output to nothing for a keyword outside the subset", () => {
    expect(misfit({ type: ["string", "null"] }, 1)).toBeUndefined();
    expect(misfit({ type: "string", pattern: "^a" }, "b")).toBeUndefined();
    expect(misfit({ enum: [1, { a: 1 }] }, { a: 2 })).toBeUndefined();
  });

  it("stops at a limit instead of holding up the other runs", () => {
    const value = new Array(MAX_CHECKS + 1).fill(1);
    expect(misfit({ type: "array", items: {} }, value)).toContain(
      "too large to be checked",
    );
  });
});
