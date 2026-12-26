import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

/**
 * The replay check (.github/replay-check) runs the image's own workflow on
 * stand-ins of its activities. A run that asks for an activity without one
 * stands still there, which only CI's Image job would show. Read as text, as
 * node-version.test.ts reads its files.
 */
const read = (file: string) =>
  readFileSync(fileURLToPath(new URL(file, import.meta.url)), "utf8");

/** Used by the workflow, but by no state that a case of the check runs. */
const IN_NO_CASE = [
  "executeOutputHandlerActivity",
  "runImageGenerateActivity",
  "runRepositoryActionActivity",
];

/** The functions the worker registers: what activities/index.ts exports. */
function registered(): string[] {
  const source = read("./activities/index.ts");
  const declared = source.matchAll(/^export async function (\w+)/gm);
  const passedOn = source.matchAll(/^export \{([^}]*)\};/gm);
  return [
    ...[...declared].map((found) => found[1]),
    ...[...passedOn].flatMap((found) => found[1].match(/\w+/g) ?? []),
  ];
}

/** The registered activities that aegis_workflow names outside comments. */
function used(): string[] {
  const code = read("./workflows/aegis-workflow.ts")
    .split("\n")
    .filter((line) => !/^\s*(\/\/|\/?\*)/.test(line))
    .join("\n");
  const words = new Set(code.match(/\w+/g));
  return registered().filter((name) => words.has(name));
}

/** The names of the check's stand-ins. */
function standIns(): string[] {
  const check = read("../.github/replay-check/check.mjs");
  const object = /^const activities = \{$([\s\S]*?)^\};$/m.exec(check)?.[1];
  return [...(object ?? "").matchAll(/^ {2}(\w+):/gm)].map((name) => name[1]);
}

describe("the replay check's stand-ins", () => {
  it("are read here as they are written", () => {
    expect(used()).toContain("fetchWorkflowDefinition");
    expect(used()).toContain("executeContainerRunActivity");
    expect(standIns()).toContain("fetchWorkflowDefinition");
    expect(standIns()).toContain("executeContainerRunActivity");
  });

  it("hold every activity the workflow uses, but those no case reaches", () => {
    const has = new Set(standIns());
    const missing = used().filter((name) => !has.has(name));
    expect(missing.sort()).toEqual(IN_NO_CASE);
  });
});
