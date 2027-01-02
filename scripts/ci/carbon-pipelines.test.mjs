// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// The Carbon pipelines of this tree (zaru ITEM-1131; Carbon SCM spec
// chapter 12; Carbon Forge ADR-0216, ADR-0217; Zaru ADR-0229): GitHub's CI
// translated into `.carbon/pipelines/*.yaml`, job by job.
//
// It fails when:
// - `.carbon/pipelines` holds any file but the two pipelines below;
// - a pipeline's envelope is not exactly `name`, `on`, `concurrency` and
//   `spec`, its name is not its file's, or its spec is not a Workflow;
// - a pipeline does not start on a cut's candidate (`cut.prepared`) and by
//   hand (`manual`, which is how a lane runs it), or starts on a landing or on
//   the cut itself (zaru ITEM-1341); security.yml's weekly cron is its
//   `schedule`;
// - a job of any `.github/workflows/*.yml` has neither its state in a
//   pipeline nor a recorded reason (JOBS below), or JOBS names a job that
//   no workflow has;
// - a literal image is not pulled from ghcr.io/100monkeys-ai/, or a Node
//   image is neither the Dockerfile's (one Node line, .nvmrc) nor the full
//   image of that line, which TEST needs for openssl and REPLAY_PREPARE for
//   curl;
// - a pipeline asks for plain http, which no run gets.
//
// It reads YAML line by line, as src/node-version.test.ts does, so it needs
// nothing installed: `node --test scripts/ci/*.test.mjs` runs it, and so
// does the PIPELINES state of aegis-temporal-worker-ci.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const read = (file) => readFileSync(join(root, file), "utf8");
const lines = (file) => read(file).split(/\r?\n/);

const CI = "aegis-temporal-worker-ci";
const SECURITY = "aegis-temporal-worker-security";

// Every GitHub job: [pipeline, ...states] when it is translated, or the
// reason it is not. Release, publish and deploy stay on GitHub until the cutover
// (Zaru ADR-0229 D1.3, D2).
const JOBS = {
  "ci.yml": {
    "lint-and-build": [CI, "LINT_AND_BUILD"],
    test: [CI, "TEST"],
    image: [CI, "IMAGE"],
    replay: [CI, "REPLAY_PREPARE", "REPLAY_RECORD_LIVE", "REPLAY_RECORD_BEFORE", "REPLAY"],
  },
  "security.yml": {
    "npm-audit": [SECURITY, "NPM_AUDIT"],
  },
  "codeql.yml": {
    codeql: "the licence of CodeQL allows it in a pipeline only for open source hosted on GitHub.com; it scans each cut on the mirror, after the cutover too (ADR-0229 D1.6, zaru ITEM-719)",
  },
  "docker-publish.yml": {
    "build-and-push": "publishes the image to ghcr.io: stays on GitHub until the cutover (ADR-0229 D2)",
    deploy: "dispatches aegis-platform-deployment's deploy-pod.yml: stays on GitHub until the cutover (ADR-0229 D2)",
    "mark-live": "records which image that deploy made live: stays on GitHub until the cutover (ADR-0229 D2)",
  },
  "npm-publish.yml": {
    verify: [CI, "LINT_AND_BUILD", "TEST"],
    publish: "publishes the npm package to GitHub Packages: stays on GitHub until the cutover (ADR-0229 D2)",
    release: "creates the GitHub release: stays on GitHub until the cutover (ADR-0229 D2)",
  },
};

const TRIGGERS = {
  [CI]: ["cut.prepared: {}", "manual: {}"],
  [SECURITY]: ["cut.prepared: {}", "manual: {}", "schedule: { cron: '0 6 * * 1' }"],
};

const pipeline = (name) => `.carbon/pipelines/${name}.yaml`;

// The full image of the Dockerfile's Node line: it has openssl, for TEST, and
// curl, for REPLAY_PREPARE.
const NODE_WITH_OPENSSL =
  "ghcr.io/100monkeys-ai/mirror/public.ecr.aws/docker/library/node@sha256:2eff7bfe375e165896a9398f15ec98647a1882909c9fb31fca16dd3e1dfe3624";

// The keys of a YAML mapping at one indent, from the line after `start`
// (a regex, or null for the document) until a line indented less.
function keys(text, indent, start) {
  const out = [];
  let inside = start === null;
  for (const line of text) {
    if (!inside) {
      inside = start.test(line);
      continue;
    }
    if (/^\s*(#.*)?$/.test(line)) continue;
    const own = line.match(/^ */)[0].length;
    if (own < indent) break;
    const m = own === indent && line.slice(indent).match(/^([A-Za-z0-9_.-]+):(.*)$/);
    if (m) out.push([m[1], m[2].trim()]);
  }
  return out;
}

const states = (name) => keys(lines(pipeline(name)), 6, /^    states:\s*$/).map(([k]) => k);

// Under `set -e` a command in front of `&&` may fail without ending the
// script: a step whose copy of the tree failed on one file went on in a folder
// without its files, and failed later with a sentence about another thing
// (aegis-architecture ITEM-566). So the copy stands on a line of its own.
test("no step copies its tree in front of &&", () => {
  for (const file of readdirSync(join(root, ".carbon/pipelines"))) {
    const hidden = lines(`.carbon/pipelines/${file}`)
      .map((line) => line.trim())
      .filter((line) => line.startsWith("cp ") && line.includes("&&"));
    assert.deepEqual(hidden, [], file);
  }
});

test(".carbon/pipelines holds the two pipelines and nothing else", () => {
  const files = readdirSync(join(root, ".carbon/pipelines")).sort();
  assert.deepEqual(files, [`${CI}.yaml`, `${SECURITY}.yaml`]);
});

for (const name of [CI, SECURITY]) {
  test(`${name}: the envelope is name, on, concurrency and spec, and spec is a Workflow`, () => {
    const text = lines(pipeline(name));
    const top = keys(text, 0, null);
    assert.deepEqual(
      top.map(([k]) => k),
      ["name", "on", "concurrency", "spec"],
    );
    assert.equal(top[0][1], name);
    assert.deepEqual(
      keys(text, 2, /^spec:\s*$/).filter(([k]) => ["apiVersion", "kind"].includes(k)),
      [
        ["apiVersion", "100monkeys.ai/v1"],
        ["kind", "Workflow"],
      ],
    );
    assert.ok(states(name).includes("START"), "the initial state START is declared");
  });

  test(`${name}: the triggers are GitHub's, translated`, () => {
    const on = keys(lines(pipeline(name)), 2, /^on:\s*$/).map(([k, v]) => `${k}: ${v}`);
    assert.deepEqual(on, TRIGGERS[name]);
  });
}

// Without it a job gets whatever the repository's or organisation's default
// gives, which a setting can widen without a change here.
test("every GitHub job says what its token may do", () => {
  for (const file of Object.keys(JOBS)) {
    const text = lines(`.github/workflows/${file}`);
    if (keys(text, 0, null).some(([k]) => k === "permissions")) continue;
    for (const job of Object.keys(JOBS[file])) {
      const own = keys(text, 4, new RegExp(`^  ${job}:\\s*$`)).map(([k]) => k);
      assert.ok(own.includes("permissions"), `${file} ${job} names no permissions`);
    }
  }
});

// The cutover removes the workflows whose jobs run on Carbon. CodeQL has no
// such job, so it needs a file of its own that starts by itself. Removing that
// file fails here, so the scan cannot end unnoticed.
test("CodeQL stays on GitHub, in a workflow that needs no other", () => {
  const file = ".github/workflows/codeql.yml";
  const text = lines(file);
  const names = (indent, start) => keys(text, indent, start).map(([k]) => k);
  assert.deepEqual(names(2, /^on:\s*$/).sort(), ["pull_request", "push", "schedule"]);
  assert.deepEqual(keys(text, 4, /^  push:\s*$/), [["branches", "[main]"]]);
  assert.deepEqual(names(2, /^jobs:\s*$/), ["codeql"]);
  assert.deepEqual(names(4, /^  codeql:\s*$/).sort(), ["name", "permissions", "runs-on", "steps"]);
  assert.match(read(file), /^      security-events: write$/m);
  assert.deepEqual(
    [...read(file).matchAll(/uses: ([^@\s]+)@/g)].map((m) => m[1]),
    ["actions/checkout", "github/codeql-action/init", "github/codeql-action/analyze"],
  );
  assert.match(read(file), /^          languages: "javascript-typescript,actions"$/m);
});

// The hours a step waits for room count against the run, and a run that names
// no limit has six (AEGIS ADR-015, Update of 2026-12-23).
test(`${CI}: the run may wait for room for hours`, () => {
  const spec = new Map(keys(lines(pipeline(CI)), 4, /^  spec:\s*$/));
  assert.equal(spec.get("timeout"), "12h");
});

// They share one large server with the other trees' runs (zaru ITEM-1341).
test(`${CI}: of every two steps, one waits for the other`, () => {
  const needs = (state) =>
    (stateText(CI, state).match(/^ {8}needs: \[(.*)\]$/m)?.[1] ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  const before = (state, seen = new Set()) => {
    for (const need of needs(state)) if (!seen.has(need)) before(need, seen.add(need));
    return seen;
  };
  const waited = states(CI).map((state) => before(state).size);
  assert.deepEqual(waited.sort((a, b) => a - b), waited.map((_, i) => i));
});

// The most memory a step used, printed at its end, is what its size is set
// from; and on an empty tree a step could pass and say nothing.
test(`${CI}: every step that reads the tree begins by saying what it saw`, () => {
  const first = [
    `            trap 'echo "memory-peak $(cat /sys/fs/cgroup/memory.peak || echo unknown)"' EXIT`,
    `            [ -n "$(ls -A /workspace)" ] || { echo "the tree is not mounted"; exit 1; }`,
    `            echo "tree-files $(find /workspace ! -type d | wc -l)"`,
  ].join("\n");
  for (const state of states(CI)) {
    const text = stateText(CI, state);
    if (!text.includes("mount_path: /workspace")) continue;
    const begins = [`set -u\n${first}`, `set -eu\n${first}`].some((head) =>
      text.includes(`          - |\n            ${head}\n`),
    );
    assert.ok(begins, `${state} does not`);
  }
});

// GitHub's Replay job, whose script starts containers, is a step in each live
// image and one with this tree's worker. The runs wait at a gate from one
// step to the next, and a step may wait for room for up to six hours.
test(`${CI}: Replay records in the live images and replays with this tree's worker`, () => {
  for (const [state, image, runs] of [
    ["REPLAY_RECORD_LIVE", "REPLAY_LIVE", "/replay/live"],
    ["REPLAY_RECORD_BEFORE", "REPLAY_BEFORE", "/replay/before"],
  ]) {
    const text = stateText(CI, state);
    assert.ok(text.includes(`        image: '{{{${image}.output.stdout}}}'\n`), `${state}: its image`);
    assert.match(text, /check\.mjs record$/m);
    assert.ok(text.includes(` ${runs}/`), `${state}: keeps its runs in ${runs}`);
  }
  const replay = stateText(CI, "REPLAY");
  for (const mode of ["replay", "finish"]) assert.match(replay, new RegExp(`check\\.mjs ${mode} `));
  const gate = read(".github/replay-check/check.mjs").match(/^const gate = .*timeout: "(\d+)s"/m);
  assert.ok(Number(gate?.[1]) >= 24 * 3600, "a run's gate outlasts the wait for room");
});

test("every GitHub job has its state in a pipeline or a recorded reason", () => {
  const workflows = readdirSync(join(root, ".github/workflows"))
    .filter((f) => /\.ya?ml$/.test(f))
    .sort();
  assert.deepEqual(workflows, Object.keys(JOBS).sort());
  for (const file of workflows) {
    const jobs = keys(lines(`.github/workflows/${file}`), 2, /^jobs:\s*$/).map(([k]) => k);
    assert.deepEqual(jobs.sort(), Object.keys(JOBS[file]).sort(), `${file}: its jobs are JOBS[${file}]`);
    for (const job of jobs) {
      const to = JOBS[file][job];
      if (typeof to === "string") {
        assert.ok(to.length > 0, `${file} ${job}: a reason`);
        continue;
      }
      const [name, ...wanted] = to;
      for (const state of wanted) {
        assert.ok(states(name).includes(state), `${file} ${job}: ${name} has the state ${state}`);
      }
    }
  }
});

test("every image is pulled from ghcr.io/100monkeys-ai/, and every Node image is the Dockerfile's", () => {
  const from = lines("Dockerfile")
    .filter((l) => /^FROM\s/i.test(l))
    .map((l) => l.split(/\s+/)[1]);
  const node = new Set(from);
  assert.equal(node.size, 1, "the Dockerfile's stages share one image");
  const [dockerfileNode] = node;
  for (const name of [CI, SECURITY]) {
    for (const line of lines(pipeline(name))) {
      const m = line.match(/^\s*(?:-\s+)?image:\s*['"]?([^'"\s#]+)/);
      if (!m || m[1].includes("{{")) continue;
      assert.match(m[1], /^ghcr\.io\/100monkeys-ai\//, `${name}: ${m[1]}`);
      if (/\/node[:@]/.test(m[1]) && m[1] !== NODE_WITH_OPENSSL) {
        assert.equal(m[1], dockerfileNode, `${name}: the Node image`);
      }
    }
  }
});

// The lines of one state of a pipeline, after its key until the next line
// indented as a state is (the next state, or the comment above it).
function stateText(name, state) {
  const text = lines(pipeline(name));
  const start = text.indexOf(`      ${state}:`);
  assert.ok(start >= 0, `${name} has the state ${state}`);
  const out = [];
  for (const line of text.slice(start + 1)) {
    if (/^ {0,6}\S/.test(line)) break;
    out.push(line);
  }
  return out.join("\n");
}

// ADR-0074 clause 5: a high or critical advisory in a production dependency
// fails the audit, and one in a dev-only dependency does not. GitHub's job
// ends in `|| true`, so it is not what this one is held to.
test(`${SECURITY}: NPM_AUDIT fails on a high advisory in a production dependency`, () => {
  const audits = stateText(SECURITY, "NPM_AUDIT")
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line.startsWith("npm audit"));
  assert.deepEqual(audits, ["npm audit --omit=dev --audit-level=high"]);
});

// GitHub's runner has openssl and node:24-slim has none: a test that runs it
// needs TEST to run in the full Node image of the same line. Installing it in
// the slim image takes plain http, as that image has no CA certificates, and
// the security context a run gets admits https alone.
test(`${CI}: TEST runs in an image with openssl when a test runs it`, () => {
  const runsOpenssl = readdirSync(join(root, "src"), { recursive: true })
    .filter((file) => file.endsWith(".test.ts"))
    .some((file) => /execFileSync\(\s*"openssl"/.test(read(join("src", file))));
  if (!runsOpenssl) return;
  const state = stateText(CI, "TEST");
  assert.ok(state.includes(`image: ${NODE_WITH_OPENSSL}`), "TEST's image");
});

test("no pipeline asks for plain http", () => {
  for (const name of [CI, SECURITY]) {
    assert.doesNotMatch(read(pipeline(name)), /protocol: http\b|ports: \[80\]/, name);
  }
});
