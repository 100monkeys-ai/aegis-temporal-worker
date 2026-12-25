import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

/**
 * docker-publish.yml says which digest it published for a commit, in the
 * names of two artifacts, so that a deploy from Carbon names a cut and runs
 * that digest (zaru ITEM-2018). Carbon Forge reads the names:
 * `published-image.<image>.sha256-<64 hex digits>`, in the run that
 * `published-image.commit-<commit>` finds. Read as text, as
 * node-version.test.ts reads its files.
 */
const workflow = readFileSync(
  fileURLToPath(
    new URL("../.github/workflows/docker-publish.yml", import.meta.url),
  ),
  "utf8",
);

/** The publish job's steps, each as its own text. */
const steps = workflow
  .slice(workflow.indexOf("  build-and-push:"), workflow.indexOf("  deploy:"))
  .split(/^ {6}- /m)
  .slice(1);

describe("the published image's record", () => {
  it("names the digest and the commit once each, after the push", () => {
    const pushed = steps.findIndex((s) => /^ {8}id: build$/m.test(s));
    expect(steps[pushed]).toContain("docker/build-push-action@");
    const recorded = steps.flatMap((step, at) => {
      const name = /^ {10}name: (published-image\..+)$/m.exec(step);
      return name ? [{ at, step, name: name[1] }] : [];
    });
    expect(recorded.map((r) => r.name)).toEqual([
      "published-image.aegis-temporal-worker.sha256-${{ steps.published.outputs.hex }}",
      "published-image.commit-${{ env.SOURCE_SHA }}",
    ]);
    for (const { at, step } of recorded) {
      expect(at).toBeGreaterThan(pushed);
      expect(step).toContain("uses: actions/upload-artifact@");
      // A release tag's push has no image tagged with its commit.
      expect(step).toContain("if: github.event_name == 'workflow_run'");
    }
  });

  it("takes the digest from the push", () => {
    const digest = steps.find((s) => /^ {8}id: published$/m.test(s));
    expect(digest).toContain("DIGEST: ${{ steps.build.outputs.digest }}");
  });
});
