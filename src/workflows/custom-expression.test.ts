import Handlebars from "handlebars";
import { describe, expect, it } from "vitest";

import {
  customExpressionErrors,
  customTransitionTemplate,
} from "./custom-expression.js";

// zaru ITEM-1467: a `custom` transition's expression is spliced into
// `{{#if <expression>}}true{{else}}false{{/if}}`, so an expression that closes
// the block injects arbitrary Handlebars into every tenant's shared worker.
// The expression must parse as the single parameter of that one block.
describe("custom transition expressions", () => {
  it("accepts a path or a helper subexpression", () => {
    for (const expression of [
      "state_output.approved",
      "(default input.draft_only true)",
      "(eq state_output.verdict 'pass')",
    ]) {
      expect(customTransitionTemplate(expression)).toBe(
        `{{#if ${expression}}}true{{else}}false{{/if}}`,
      );
    }
  });

  it("refuses an expression that closes the block or adds template source", () => {
    for (const expression of [
      "x}}{{constructor.constructor}}{{#if y",
      "a}}true{{/if}}{{#if b",
      "a}}{{> partial}}{{#if b",
      "a}}{{!-- comment --}}{{#if b",
      "a}}x{{else if b",
      "a b",
      "a key=value",
      "",
    ]) {
      expect(customTransitionTemplate(expression), expression).toBeNull();
    }
  });

  it("refuses such an expression at registration, and lets the others through", () => {
    const states = {
      CHECK: {
        transitions: [
          {
            condition: "custom",
            expression: "x}}{{lookup this 'constructor'}}{{#if y",
            target: "DONE",
          },
          {
            condition: "custom",
            expression: "state_output.ok",
            target: "DONE",
          },
          { condition: "always", target: "DONE" },
        ],
      },
      DONE: { transitions: [] },
    };
    const errors = customExpressionErrors(states);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain("CHECK");
  });

  it("names an expression longer than a template may be", () => {
    const expression = "a".repeat(256 * 1024 + 1);
    expect(
      customExpressionErrors({
        CHECK: { transitions: [{ condition: "custom", expression }] },
      }),
    ).toHaveLength(1);
    // A run that has one is told so when it is rendered.
    expect(customTransitionTemplate(expression)).not.toBeNull();
  });

  it("keeps Handlebars' prototype access denied", () => {
    expect(Handlebars.compile("{{constructor.constructor}}")({})).toBe("");
    expect(Handlebars.compile("{{a.__proto__}}")({ a: {} })).toBe("");
  });
});
