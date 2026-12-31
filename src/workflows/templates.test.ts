import { describe, expect, it } from "vitest";

import {
  CACHE_KEY_HELPERS,
  MAX_BLOCKS,
  MAX_BLOCKS_WITHIN,
  MAX_CALLS_WITHIN,
  MAX_STEPS,
  MAX_TEMPLATE_LENGTH,
  MAX_TEXT_LENGTH,
  renderWithinLimits,
  TemplateRefused,
  TemplateUse,
} from "./templates.js";

const DATA = {
  a: "<b>",
  n: 3,
  no: false,
  list: [1, 2],
  map: { x: 1, y: 2 },
  text: " One\ntwo ",
};

function refusal(template: string, data: unknown = DATA): string {
  try {
    renderWithinLimits(template, data, false);
  } catch (error) {
    if (error instanceof TemplateRefused) return error.message;
    throw error;
  }
  throw new Error(`${template.slice(0, 80)} was taken`);
}

describe("a template within its limits", () => {
  it("renders as written", () => {
    const cases: Array<[string, string]> = [
      ["", ""],
      ["{{a}} {{{a}}} {{&a}} {{n}} {{no}}", "&lt;b&gt; <b> <b> 3 false"],
      ["{{list}} {{{list}}}", "1,2 1,2"],
      ["{{#each list}}{{@index}}:{{this}}{{#unless @last}},{{/unless}}{{/each}}", "0:1,1:2"],
      ["{{#each map as |v k|}}{{k}}={{v}};{{/each}}", "x=1;y=2;"],
      ["{{#each none}}x{{else}}none{{/each}}", "none"],
      ["{{#if no}}1{{else if n}}2{{else}}3{{/if}}", "2"],
      ["{{#list}}[{{this}}]{{/list}}{{#with map}}{{x}}{{/with}}", "[1][2]1"],
      ["{{#each list}}\n- {{this}}\n{{/each}}\nend", "- 1\n- 2\nend"],
      ["{{upper a}}|{{trim text}}|{{first_line text}}", "&lt;B&gt;|One\ntwo|One"],
      ["{{{json map}}} {{{keys map}}} {{length map}}", '{"x":1,"y":2} ["x","y"] 2'],
      ['{{default none.value "n/a"}} {{lookup map "x"}}', "n/a 1"],
    ];
    for (const [template, text] of cases) {
      expect(renderWithinLimits(template, DATA, false), template).toBe(text);
    }
    expect(renderWithinLimits("{{a}}", DATA, true)).toBe("<b>");
  });

  it("renders log to nothing", () => {
    const data = { ...DATA, log: "kept" };
    expect(renderWithinLimits("[{{log a}}{{log}}]", data, false)).toBe("[]");
  });

  it("still fails on a missing key, as an error of its own", () => {
    expect(() => renderWithinLimits("{{none}}", DATA, false)).toThrow(
      /not defined/,
    );
    expect(() =>
      renderWithinLimits("{{none}}", DATA, false),
    ).not.toThrow(TemplateRefused);
  });

  it("takes no parts", () => {
    for (const template of [
      "{{> note}}",
      "{{#> note}}x{{/note}}",
      '{{#*inline "note"}}x{{/inline}}',
      "{{#if n}}{{> note}}{{/if}}",
    ]) {
      expect(refusal(template)).toContain("parts");
    }
  });

  it("counts blocks and calls inside each other", () => {
    const blocks = (n: number) =>
      "{{#if n}}".repeat(n) + "x" + "{{/if}}".repeat(n);
    expect(renderWithinLimits(blocks(MAX_BLOCKS_WITHIN), DATA, false)).toBe("x");
    expect(refusal(blocks(MAX_BLOCKS_WITHIN + 1))).toContain("inside each other");
    const calls = (n: number) =>
      "{{length " + "(json ".repeat(n) + "n" + ")".repeat(n) + "}}";
    expect(() =>
      renderWithinLimits(calls(MAX_CALLS_WITHIN), DATA, false),
    ).not.toThrow();
    expect(refusal(calls(MAX_CALLS_WITHIN + 1))).toContain("inside each other");
    expect(refusal("{{#if n}}{{/if}}".repeat(MAX_BLOCKS + 1))).toContain(
      `${MAX_BLOCKS} blocks`,
    );
  });

  it("has a limit on its length and on its text's", () => {
    expect(refusal("x".repeat(MAX_TEMPLATE_LENGTH + 1))).toContain("longer than");
    const data = { part: "x".repeat(MAX_TEXT_LENGTH / 4) };
    expect(
      renderWithinLimits("{{part}}".repeat(4), data, false),
    ).toHaveLength(MAX_TEXT_LENGTH);
    for (const template of ["{{part}}", "{{{part}}}"]) {
      expect(refusal(template.repeat(4) + ".", data)).toContain("its text");
    }
  });

  it("has a limit on how often its blocks are filled in", () => {
    const data = { a: new Array(1000).fill(0) };
    expect(renderWithinLimits("{{#each a}}{{/each}}", data, false)).toBe("");
    for (const template of [
      "{{#each a}}{{#each @root.a}}{{/each}}{{/each}}",
      "{{#a}}{{#@root.a}}{{/@root.a}}{{/a}}",
    ]) {
      expect(refusal(template, data)).toContain(`${MAX_STEPS} times`);
    }
  });

  it("counts the templates of one use together", () => {
    const data = { word: "123456", list: new Array(1000).fill(0) };
    const texts = new TemplateUse(12);
    expect(renderWithinLimits("{{word}}", data, false, texts)).toBe("123456");
    expect(renderWithinLimits("{{word}}", data, false, texts)).toBe("123456");
    expect(() => renderWithinLimits("{{word}}", data, false, texts)).toThrow(
      "larger than 12 bytes",
    );
    // Nothing more is rendered for it.
    expect(() => renderWithinLimits("", data, false, texts)).toThrow(
      TemplateRefused,
    );

    const rounds = new TemplateUse();
    const some = "{{#each list}}{{#if this}}{{/if}}{{/each}}";
    expect(() => {
      for (let i = 0; i < MAX_STEPS / 1000; i++) {
        renderWithinLimits(some, data, false, rounds);
      }
    }).toThrow(`${MAX_STEPS} times`);
  });

  it("weighs a text as it is sent", () => {
    const data = { text: '"\n' };
    expect(
      renderWithinLimits("{{{text}}}", data, false, new TemplateUse(4)),
    ).toBe('"\n');
    expect(() =>
      renderWithinLimits("{{{text}}}", data, false, new TemplateUse(3)),
    ).toThrow(TemplateRefused);
  });

  it("renders without limits what is only repeated", () => {
    const long = "x".repeat(MAX_TEMPLATE_LENGTH + 1);
    expect(
      renderWithinLimits(long, DATA, false, new TemplateUse(1, false)),
    ).toHaveLength(long.length);
  });

  it("names files to be hashed in a cache key, and nowhere else", () => {
    const key = (template: string) =>
      renderWithinLimits(
        template,
        DATA,
        false,
        new TemplateUse(),
        CACHE_KEY_HELPERS,
      );
    expect(key('{{lower "N"}}-{{hash_files "a b" "c)@d"}}')).toBe(
      "n-@files(f=a%20b&f=c)%40d)@",
    );
    for (const none of ["{{hash_files n}}", '{{hash_files ""}}']) {
      expect(() => key(none)).toThrow("the paths of files");
    }
    expect(() =>
      renderWithinLimits('{{hash_files "a"}}', DATA, false),
    ).toThrow();
  });

  it("has a limit on what its helpers make", () => {
    const data = { long: "x".repeat(4 * 1024 * 1024) };
    expect(refusal("{{length (upper long)}}".repeat(9), data)).toContain(
      "characters",
    );
  });
});
