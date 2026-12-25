// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// The shape of npm-publish.yml (zaru ITEM-1937). It fails when:
// - the workflow grants write access to every job, or the jobs' own grants
//   are anything but `packages` for publish and `contents` for release;
// - a checkout keeps credentials;
// - the job that is given the registry token restores a cache, installs
//   with install scripts on, or publishes with lifecycle scripts on;
// - the token is given to any step but the one that publishes.
//
// It reads YAML line by line, as carbon-pipelines.test.mjs does, so it needs
// nothing installed: `node --test scripts/ci/*.test.mjs` runs it.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const FILE = ".github/workflows/npm-publish.yml";
const text = readFileSync(join(root, FILE), "utf8").split(/\r?\n/);

// The lines before `jobs:`, and each job's lines by its id.
function parts() {
  const at = text.indexOf("jobs:");
  assert.notEqual(at, -1, `${FILE} has jobs`);
  const jobs = {};
  let id = null;
  for (const line of text.slice(at + 1)) {
    const m = /^ {2}([A-Za-z0-9_-]+):\s*$/.exec(line);
    if (m) {
      id = m[1];
      jobs[id] = [];
    } else if (id) {
      jobs[id].push(line);
    }
  }
  return { head: text.slice(0, at), jobs };
}

const { head, jobs } = parts();

// What a `permissions:` mapping at this indent grants write access to.
function writes(lines, indent) {
  const start = lines.indexOf(`${indent}permissions:`);
  const out = [];
  if (start === -1) return out;
  const entry = new RegExp(`^${indent}  ([a-z-]+): ([a-z]+)\\s*$`);
  for (const line of lines.slice(start + 1)) {
    const m = entry.exec(line);
    if (!m) break;
    if (m[2] === "write") out.push(m[1]);
  }
  return out;
}

// A job's steps, each as its lines.
function steps(lines) {
  const out = [];
  for (const line of lines) {
    if (/^ {6}- /.test(line)) out.push([]);
    if (out.length > 0) out[out.length - 1].push(line);
  }
  return out;
}

test("write access is granted to the job that needs it, alone", () => {
  assert.deepEqual(writes(head, ""), [], `${FILE} grants write access to every job`);
  const granted = {};
  for (const [id, lines] of Object.entries(jobs)) granted[id] = writes(lines, "    ");
  assert.deepEqual(granted, { verify: [], publish: ["packages"], release: ["contents"] });
});

test("no checkout keeps credentials", () => {
  for (const [id, lines] of Object.entries(jobs)) {
    const checkouts = lines.filter((l) => /uses: actions\/checkout@/.test(l)).length;
    const without = lines.filter((l) => /^\s+persist-credentials: false\s*$/.test(l)).length;
    assert.equal(without, checkouts, `${id}: ${checkouts} checkouts, ${without} keeping no credentials`);
  }
});

test("the job that is given the registry token restores no cache and runs no install or lifecycle script", () => {
  const holders = Object.keys(jobs).filter((id) => jobs[id].some((l) => l.includes("NODE_AUTH_TOKEN")));
  assert.deepEqual(holders, ["publish"]);
  const lines = jobs.publish;
  assert.deepEqual(lines.filter((l) => /^\s+cache:/.test(l)), [], "publish restores no cache");
  const npm = lines.map((l) => l.trim()).filter((l) => /^(run: )?npm (ci|install|publish)\b/.test(l));
  assert.ok(npm.some((l) => l.startsWith("run: npm ci ")), "publish installs with npm ci");
  for (const line of npm) assert.match(line, / --ignore-scripts\b/, `publish: \`${line}\``);
});

test("the registry token is given to the step that publishes, alone", () => {
  const holders = steps(jobs.publish).filter((s) => s.some((l) => l.includes("NODE_AUTH_TOKEN")));
  assert.equal(holders.length, 1, "one step of publish holds the token");
  const run = holders[0].map((l) => l.trim()).filter((l) => l.startsWith("run:"));
  assert.deepEqual(run, ["run: npm publish --ignore-scripts --tag beta"]);
});
