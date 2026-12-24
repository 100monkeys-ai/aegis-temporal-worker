// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// CI replays runs begun on the live worker on the new one before an image is
// published (zaru ITEM-1980). This holds the two halves together: ci.yml's
// job asks live.sh which image is live, and Docker Publish tells it only
// after a deploy. live.sh runs here against a registry played by a stand-in
// for curl and docker.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const read = (file) => readFileSync(join(root, file), "utf8");
const IMAGE = "ghcr.io/100monkeys-ai/aegis-temporal-worker";

/** Runs live.sh against a registry whose tags are `tags`: a digest, or a status to answer. */
function live(tags, ...args) {
  const dir = mkdtempSync(join(tmpdir(), "live-"));
  const answers = Object.entries(tags)
    .map(([tag, to]) =>
      typeof to === "number"
        ? `  */manifests/${tag}) printf 'HTTP/2 ${to}\\r\\n' ;;`
        : `  */manifests/${tag}) printf 'HTTP/2 200\\r\\nDocker-Content-Digest: ${to}\\r\\n' ;;`,
    )
    .join("\n");
  writeFileSync(
    join(dir, "curl"),
    `#!/usr/bin/env bash\nfor url; do :; done\ncase "$url" in\n  */token*) echo '{"token":"t"}' ;;\n${answers}\n  *) printf 'HTTP/2 404\\r\\n' ;;\nesac\n`,
  );
  writeFileSync(join(dir, "docker"), `#!/usr/bin/env bash\necho "$*" >>"${dir}/docker.log"\n`);
  writeFileSync(join(dir, "docker.log"), "");
  for (const name of ["curl", "docker"]) chmodSync(join(dir, name), 0o755);
  const ran = spawnSync("bash", [join(root, ".github/replay-check/live.sh"), ...args], {
    encoding: "utf8",
    env: { ...process.env, PATH: `${dir}${delimiter}${process.env.PATH}` },
  });
  return {
    status: ran.status,
    out: ran.stdout.split("\n").filter(Boolean),
    did: readFileSync(join(dir, "docker.log"), "utf8").split("\n").filter(Boolean),
  };
}

test("list names the live image and the one before it", () => {
  const { status, out } = live({ live: "sha256:b", "live-before": "sha256:a", latest: "sha256:c" }, "list");
  assert.equal(status, 0);
  assert.deepEqual(out, [`${IMAGE}@sha256:b`, `${IMAGE}@sha256:a`]);
});

test("list takes latest until an image is marked live", () => {
  assert.deepEqual(live({ latest: "sha256:c" }, "list").out, [`${IMAGE}@sha256:c`]);
});

test("list fails when the registry does not answer, and never names another image", () => {
  const { status, out } = live({ live: 503, latest: "sha256:c" }, "list");
  assert.notEqual(status, 0);
  assert.deepEqual(out, []);
});

test("mark moves live to live-before, once", () => {
  const first = live({ "sha-1234567": "sha256:c", live: "sha256:b" }, "mark", "sha-1234567");
  assert.equal(first.status, 0);
  assert.deepEqual(first.did, [
    `buildx imagetools create -t ${IMAGE}:live-before ${IMAGE}@sha256:b`,
    `buildx imagetools create -t ${IMAGE}:live ${IMAGE}@sha256:c`,
  ]);
  const again = live({ "sha-1234567": "sha256:c", live: "sha256:c" }, "mark", "sha-1234567");
  assert.equal(again.status, 0);
  assert.deepEqual(again.did, []);
});

test("CI replays on every image live.sh lists, and an image is marked live only after its deploy", () => {
  const ci = read(".github/workflows/ci.yml").split(/^  replay:$/m)[1];
  assert.ok(ci, "ci.yml has the job replay");
  assert.match(ci, /images="\$\(\.github\/replay-check\/live\.sh list\)"/);
  assert.match(ci, /\.github\/replay-check\/run\.sh "\$old" aegis-temporal-worker:ci/);
  const publish = read(".github/workflows/docker-publish.yml").split(/^  mark-live:$/m)[1];
  assert.ok(publish, "docker-publish.yml has the job mark-live");
  assert.match(publish, /^    needs: \[deploy\]$/m);
  assert.match(publish, /live\.sh mark "sha-\$\{SOURCE_SHA:0:7\}"/);
});
