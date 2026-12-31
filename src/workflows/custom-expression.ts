/**
 * `custom` transition expressions (zaru ITEM-1467).
 *
 * A `custom` transition is evaluated by rendering
 * `{{#if <expression>}}true{{else}}false{{/if}}` against the blackboard. The
 * expression was spliced into that source unchecked, so an author could close
 * the block and run arbitrary Handlebars in the worker every tenant shares.
 * Here the built template is parsed with Handlebars' own grammar and admitted
 * only when it is exactly one `if` block with one parameter (a path, literal
 * or helper subexpression), no hash, and the literal `true` and `false`
 * branches; anything else is refused at registration and evaluates false.
 */
import Handlebars from "handlebars";

import { MAX_TEMPLATE_LENGTH } from "./templates.js";

interface AstProgram {
  body: AstNode[];
}

interface AstNode {
  type: string;
  value?: unknown;
  path?: { original?: unknown };
  params?: unknown[];
  hash?: { pairs?: unknown[] };
  program?: AstProgram;
  inverse?: AstProgram;
}

/** The template a `custom` expression is evaluated with, or null when the
 * expression is not the single parameter of one `if` block. */
export function customTransitionTemplate(expression: string): string | null {
  if (typeof expression !== "string" || expression.trim() === "") return null;
  const template = `{{#if ${expression}}}true{{else}}false{{/if}}`;
  let program: AstProgram;
  try {
    program = Handlebars.parse(template) as unknown as AstProgram;
  } catch {
    return null;
  }
  return isSingleIfBlock(program) ? template : null;
}

function isSingleIfBlock(program: AstProgram): boolean {
  if (program.body.length !== 1) return false;
  const block = program.body[0];
  return (
    block.type === "BlockStatement" &&
    block.path?.original === "if" &&
    block.params?.length === 1 &&
    (block.hash?.pairs?.length ?? 0) === 0 &&
    isOnlyText(block.program, "true") &&
    isOnlyText(block.inverse, "false")
  );
}

function isOnlyText(program: AstProgram | undefined, text: string): boolean {
  return (
    program !== undefined &&
    program.body.length === 1 &&
    program.body[0].type === "ContentStatement" &&
    program.body[0].value === text
  );
}

interface StateWithTransitions {
  transitions?: Array<{ condition?: string; expression?: string }>;
}

/** One sentence per `custom` transition whose expression is refused. A
 * custom transition with no expression keeps its old meaning (false). */
export function customExpressionErrors(
  states: Record<string, StateWithTransitions | undefined> | undefined,
): string[] {
  const errors: string[] = [];
  for (const [name, state] of Object.entries(states ?? {})) {
    for (const transition of state?.transitions ?? []) {
      const expression = transition?.expression;
      if (
        transition?.condition === "custom" &&
        typeof expression === "string" &&
        expression.trim() !== "" &&
        (expression.length > MAX_TEMPLATE_LENGTH ||
          customTransitionTemplate(expression) === null)
      ) {
        errors.push(
          `state ${name}: custom transition expression ${JSON.stringify(expression)} is not a single Handlebars expression`,
        );
      }
    }
  }
  return errors;
}
