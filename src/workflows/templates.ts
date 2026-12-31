/**
 * The blackboard's templates: their helpers, their engine and their limits.
 *
 * Every run's templates render on the threads that all runs share, so a
 * template asks for a bounded amount of work whatever its data. The limits
 * count and read no clock: a run's history replays to the same text.
 */
import Handlebars from "handlebars";

import { jsonBytes } from "../step-outputs.js";

/** How long a template may be. */
export const MAX_TEMPLATE_LENGTH = 256 * 1024;
/** How long the text it renders to may be. What a block gives is counted again
 *  where the block stands. */
export const MAX_TEXT_LENGTH = 8 * 1024 * 1024;
/** How many blocks may stand inside each other; each `{{else if}}` is one. */
export const MAX_BLOCKS_WITHIN = 32;
/** How many calls (`(length x)`) may stand inside each other in one tag. */
export const MAX_CALLS_WITHIN = 16;
/** How many blocks a template may have. */
export const MAX_BLOCKS = 2_000;
/** How many values, helpers and rounds of blocks may be filled in for one use. */
export const MAX_STEPS = 200_000;
/** How much text the helpers of one use may read and make, and its blocks and
 *  templates may give. */
export const MAX_MADE_LENGTH = 64 * 1024 * 1024;

/** A template over a limit. The message is a sentence for its author. */
export class TemplateRefused extends Error {
  constructor(sentence: string) {
    super(`a template cannot be used: ${sentence}`);
    this.name = "TemplateRefused";
  }
}

// Register Handlebars helpers (idempotent if registered multiple times in sandbox)
Handlebars.registerHelper("length", (value: any) => {
  if (Array.isArray(value)) return value.length;
  if (typeof value === "string") return value.length;
  if (typeof value === "object" && value !== null)
    return Object.keys(value).length;
  return 0;
});
Handlebars.registerHelper("upper", (str: string) => (str || "").toUpperCase());
Handlebars.registerHelper("lower", (str: string) => (str || "").toLowerCase());
Handlebars.registerHelper("trim", (str: string) => (str || "").trim());
// ADR-031: additional helpers for blackboard context hydration
Handlebars.registerHelper("json", (value: any) => JSON.stringify(value));
Handlebars.registerHelper("first_line", (str: string) =>
  (str || "").split("\n")[0].trim(),
);
Handlebars.registerHelper("default", (value: any, fallback: any) =>
  value !== null && value !== undefined && value !== "" ? value : fallback,
);
Handlebars.registerHelper("keys", (obj: any) => {
  let target = obj;
  // If the value is a JSON string, parse it first
  if (typeof target === "string") {
    try {
      target = JSON.parse(target);
    } catch {
      return "[]";
    }
  }
  if (target && typeof target === "object" && !Array.isArray(target)) {
    return JSON.stringify(Object.keys(target));
  }
  return "[]";
});

/**
 * What templates that are used together have used, such as those of one step.
 * Once they are over a limit, no more of them are rendered.
 */
export class TemplateUse {
  steps = 0;
  made = 0;
  /** What the last of them has written. */
  written = 0;
  /** What their texts weigh as they are sent. */
  weighs = 0;
  refused?: TemplateRefused;
  /** The number of the refusal they are repeated under, for a run that an
   *  older worker took past them. */
  repeatedAs?: number;

  /** Their texts weigh at most `most` bytes. Without limits, for a text that
   *  was rendered before and is only repeated. */
  constructor(
    readonly most: number = MAX_TEXT_LENGTH,
    readonly limited = true,
  ) {}
}

/** The use of the template that renders now. Rendering never waits, so one
 *  template renders at a time. */
let used = new TemplateUse();

function over(sentence: string): void {
  if (!used.limited) return;
  used.refused = new TemplateRefused(sentence);
  throw used.refused;
}

function step(): void {
  used.steps += 1;
  if (used.steps > MAX_STEPS) {
    over(`its values and blocks were filled in more than ${MAX_STEPS} times`);
  }
}

function made(length: number): void {
  used.made += length;
  if (used.made > MAX_MADE_LENGTH) {
    over(
      `its helpers and blocks made more than ${MAX_MADE_LENGTH} characters`,
    );
  }
}

/** A value as it is written into the text: escaped, or as it is. */
function written(value: unknown, asItIs?: boolean): string {
  step();
  const text = !asItIs
    ? Handlebars.escapeExpression(value as string)
    : value === null || value === undefined
      ? ""
      : String(value);
  used.written += text.length;
  if (used.written > MAX_TEXT_LENGTH) tooLong();
  return text;
}

function tooLong(): void {
  over(`its text is longer than ${MAX_TEXT_LENGTH} characters`);
}

/** The helpers that read a text through or make one. */
const TEXT_HELPERS: ReadonlySet<string> = new Set([
  "upper",
  "lower",
  "trim",
  "json",
  "first_line",
  "keys",
]);

/** `helper`, with each call, each body it fills in and the text it makes
 *  counted. */
function counted(
  name: string,
  helper: Handlebars.HelperDelegate,
): Handlebars.HelperDelegate {
  const filled =
    (body: Handlebars.TemplateDelegate): Handlebars.TemplateDelegate =>
    (...args) => {
      step();
      const text = body(...args);
      made(text.length);
      return text;
    };
  return function (this: unknown, ...args: any[]) {
    step();
    const last = args.length - 1;
    const options = args[last];
    if (typeof options?.fn === "function") {
      args[last] = {
        ...options,
        fn: filled(options.fn),
        inverse: filled(options.inverse),
      };
    }
    const [value] = args;
    if (TEXT_HELPERS.has(name) && typeof value === "string") {
      made(value.length);
    }
    const result = (helper as (...args: any[]) => unknown).apply(this, args);
    if (TEXT_HELPERS.has(name) && typeof result === "string") {
      made(result.length);
    }
    // The keys of an object are listed to be counted.
    if (name === "length" && typeof value === "object") made(Number(result));
    return result;
  };
}

interface TemplateSpec {
  main: (
    this: unknown,
    container: { escapeExpression: typeof written },
    ...rest: unknown[]
  ) => unknown;
}

/**
 * The blackboard's template engine (AEGIS DEC-31 c3, CLAUSE-474): templates
 * compile in strict mode, so a missing key in a value expression (the typo
 * `{{GENRATE.output}}`) fails instead of rendering empty. A path read as a
 * helper's parameter (`{{#if human.feedback}}`, `{{default X.y "n/a"}}`) reads
 * a missing step as undefined, as the orchestrator's strict Handlebars does,
 * so optional values stay testable: handlebars.js strict mode alone reads
 * such a path without a null check and throws a TypeError. Its helpers are
 * the ones registered above.
 */
type TemplateCompiler = new (...args: any[]) => {
  nameLookup(parent: unknown, name: string, type?: string): unknown;
  aliasable(name: string): unknown;
  appendToBuffer(source: unknown): unknown;
  popStack(): unknown;
  pushSource(source: unknown): void;
};
const strictTemplates = Handlebars.create();
{
  // The built-in block helpers call each other by the engine they belong to,
  // so this engine keeps its own.
  const helpers = { ...Handlebars.helpers, ...strictTemplates.helpers };
  for (const [name, helper] of Object.entries(helpers)) {
    strictTemplates.registerHelper(name, counted(name, helper));
  }
  // A template writes to its text only. The helper stays, as a text that names
  // it has nothing in that place.
  strictTemplates.registerHelper(
    "log",
    counted("log", () => undefined),
  );
}
{
  const env = strictTemplates as unknown as {
    JavaScriptCompiler: TemplateCompiler;
  };
  const Base = env.JavaScriptCompiler;
  class NullSafeLookupCompiler extends Base {
    nameLookup(parent: unknown, name: string, type?: string): unknown {
      const lookup = super.nameLookup(parent, name, type);
      if (type !== "context" && type !== "data") return lookup;
      return ["(", parent, " != null ? ", lookup, " : undefined)"];
    }

    /** An unescaped value is written the way an escaped one is, so that both
     *  are counted (`written` below). */
    append(): void {
      this.pushSource(
        this.appendToBuffer([
          this.aliasable("container.escapeExpression"),
          "(",
          this.popStack(),
          ", true)",
        ]),
      );
    }
  }
  // Child programs (block bodies) compile with the same class.
  (
    NullSafeLookupCompiler.prototype as unknown as { compiler: unknown }
  ).compiler = NullSafeLookupCompiler;
  env.JavaScriptCompiler = NullSafeLookupCompiler;

  const engine = strictTemplates as unknown as {
    template(spec: TemplateSpec): unknown;
  };
  const template = engine.template;
  engine.template = (spec) => {
    const main = spec.main;
    spec.main = function (this: unknown, container, ...rest) {
      container.escapeExpression = written;
      return main.call(this, container, ...rest);
    };
    return template(spec);
  };
}

/** Helpers that only some templates have, by name. */
export type TemplateHelpers = Readonly<
  Record<string, Handlebars.HelperDelegate>
>;

/**
 * What a cache key has beside the other helpers (AEGIS ADR-050 E11):
 * `{{hash_files "apps/web/package-lock.json"}}`. The worker holds no files, so
 * the helper names them, encoded, between `@files(` and `)@`; the orchestrator
 * puts their hash there from the run's tree. In any other template it is a
 * missing helper.
 */
export const CACHE_KEY_HELPERS: TemplateHelpers = {
  hash_files: counted("hash_files", (...args: unknown[]) => {
    // Handlebars passes its own options last.
    const files = args.slice(0, -1);
    if (
      files.length === 0 ||
      !files.every((file) => typeof file === "string" && file !== "")
    ) {
      throw new Error("hash_files takes the paths of files in the run's tree");
    }
    const named = files.map((file) => `f=${encodeURIComponent(String(file))}`);
    return new Handlebars.SafeString(`@files(${named.join("&")})@`);
  }),
};

interface TemplateNode {
  type: string;
  body?: TemplateNode[];
  program?: TemplateNode;
  inverse?: TemplateNode;
  path?: TemplateNode;
  params?: TemplateNode[];
  hash?: { pairs: Array<{ value: TemplateNode }> };
}

/** Refuse a template with parts, or whose blocks or calls stand too deep
 *  inside each other. It goes no deeper itself. */
function checkShape(template: TemplateNode): void {
  let blocks = 0;
  const unread = [{ node: template, within: 0, calls: 0 }];
  for (let next = unread.pop(); next; next = unread.pop()) {
    const { node } = next;
    let { within, calls } = next;
    if (/^(Partial|Decorator)/.test(node.type)) {
      throw new TemplateRefused(
        "it defines or includes parts ({{> }}, {{#* }}); a template stands alone",
      );
    }
    if (node.type === "BlockStatement") {
      blocks += 1;
      within += 1;
      if (within > MAX_BLOCKS_WITHIN) {
        throw new TemplateRefused(
          `it has more than ${MAX_BLOCKS_WITHIN} blocks inside each other`,
        );
      }
      if (blocks > MAX_BLOCKS) {
        throw new TemplateRefused(`it has more than ${MAX_BLOCKS} blocks`);
      }
    }
    if (node.type === "SubExpression") {
      calls += 1;
      if (calls > MAX_CALLS_WITHIN) {
        throw new TemplateRefused(
          `it has more than ${MAX_CALLS_WITHIN} calls inside each other`,
        );
      }
    }
    const inside = [
      ...(node.body ?? []),
      node.program,
      node.inverse,
      node.path,
      ...(node.params ?? []),
      ...(node.hash?.pairs ?? []).map((pair) => pair.value),
    ];
    for (const child of inside) {
      if (child) unread.push({ node: child, within, calls });
    }
  }
}

/**
 * `template` rendered with `context`, strictly. Throws {@link TemplateRefused}
 * for a template over a limit, and the engine's own error for one it cannot
 * read or render. It is counted with the other templates of `use`, and has
 * `helpers` beside those that every template has.
 */
export function renderWithinLimits(
  template: string,
  context: unknown,
  noEscape: boolean,
  use = new TemplateUse(),
  helpers: TemplateHelpers = {},
): string {
  if (typeof template !== "string") throw new Error("a template is a text");
  if (use.refused) throw use.refused;
  if (use.limited && template.length > MAX_TEMPLATE_LENGTH) {
    throw new TemplateRefused(
      `it is longer than ${MAX_TEMPLATE_LENGTH} characters`,
    );
  }
  const program = strictTemplates.parseWithoutProcessing(template);
  if (use.limited) checkShape(program as unknown as TemplateNode);
  used = use;
  made(use.written);
  use.written = 0;
  const text = strictTemplates.compile(program, { strict: true, noEscape })(
    context,
    { helpers: { ...helpers } },
  );
  if (!use.limited) return text;
  if (text.length > MAX_TEXT_LENGTH) tooLong();
  use.weighs += jsonBytes(text) - 2;
  if (use.weighs > use.most) {
    over(
      `its text, with the texts beside it, is larger than ${use.most} bytes`,
    );
  }
  return text;
}
