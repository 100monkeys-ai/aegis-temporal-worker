/**
 * The samples in this worker's code and tests use invented values: host
 * names nobody runs, and addresses of the documentation ranges
 * (192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24) or of a private range.
 */
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const src = dirname(fileURLToPath(import.meta.url));

// Written in halves, so that this file does not hold them.
const HOSTS = new RegExp(
  `\\b(?:${["nuclear", "vm"].join("-")}|${["aegis", "node"].join("-")})-\\d+`,
  "g",
);
const RANGES = [`10.${121}.`, `10.${110}.`];
const PUBLIC = Array(4).fill(8).join(".");
const RESERVED =
  /^(?:0|10|127|22[4-9]|23\d|24\d|25[0-5])\.|^192\.168\.|^172\.(?:1[6-9]|2\d|3[01])\.|^169\.254\.|^192\.0\.2\.|^198\.51\.100\.|^203\.0\.113\./;

function realValues(text: string): string[] {
  const addresses = (
    text.match(/(?<![\d.])\d{1,3}(?:\.\d{1,3}){3}(?![\d.]*\d)/g) ?? []
  ).filter(
    (address) =>
      address.split(".").every((part) => Number(part) <= 255) &&
      (!RESERVED.test(address) ||
        RANGES.some((range) => address.startsWith(range))),
  );
  return [...(text.match(HOSTS) ?? []), ...addresses];
}

describe("sample values", () => {
  it("the check tells an example from a public address", () => {
    expect(realValues("192.0.2.10 198.51.100.7 203.0.113.9 10.0.0.1")).toEqual(
      [],
    );
    expect(realValues(`at ${PUBLIC}:53`)).toEqual([PUBLIC]);
    expect(realValues(`${RANGES[0]}0.9`)).toHaveLength(1);
  });

  it("every source file uses example values", () => {
    const files = readdirSync(src, { recursive: true })
      .map(String)
      .filter((file) => file.endsWith(".ts"));
    expect(files.length).toBeGreaterThan(10);
    expect(
      files.flatMap((file) =>
        realValues(readFileSync(join(src, file), "utf8")).map(
          (value) => `${file}: ${value}`,
        ),
      ),
    ).toEqual([]);
  });
});
