import { describe, expect, it } from "vitest";
import {
  fitted,
  jsonBytes,
  keptSteps,
  lastPart,
  MOST_SENT,
  once,
  SendingRoom,
  shortened,
} from "./step-outputs.js";

const KIB = 1024;
const MIB = 1024 * KIB;
const bytes = (text: string) => Buffer.byteLength(text);
const LINE = /\n\[(\d+) bytes left out here\.[^\]]*\]\n/;

/** A ContainerRun state's result, as the workflow keeps it. */
const ran = (stdout: string, stderr = "") => ({
  status: "success",
  output: { exit_code: 0, stdout, stderr },
  exit_code: 0,
  stdout,
  stderr,
});

describe("jsonBytes", () => {
  it("weighs what the JSON weighs in UTF-8", () => {
    for (const value of [
      'aé─😀\u001b\n"\\\u007f',
      "\ud800 alone",
      { a: [1, null, "x"], b: { c: true } },
    ]) {
      expect(jsonBytes(value)).toBe(Buffer.byteLength(JSON.stringify(value)));
    }
    expect(jsonBytes(undefined)).toBe(0);
  });
});

describe("shortened", () => {
  it.each(["x", "é", "─", "😀", "\u001b", '"', "\n", "\0"])(
    "keeps both ends of a long text of %j and counts what it leaves out",
    (filler) => {
      const text = `it began\n${filler.repeat(400_000 / bytes(filler))}\n97 passed\n`;
      const once = shortened(text, 100_001);
      const twice = shortened(once, 30_000);
      for (const [short, most] of [
        [once, 100_001],
        [twice, 30_000],
      ] as const) {
        expect(jsonBytes(short)).toBeLessThanOrEqual(most + 2);
        expect(jsonBytes(short)).toBeGreaterThan(most - 300);
        expect(short.startsWith("it began\n")).toBe(true);
        expect(short.endsWith("\n97 passed\n")).toBe(true);
        expect((short as any).isWellFormed()).toBe(true);
        const [line, leftOut] = LINE.exec(short) ?? ["", ""];
        const kept = bytes(short) - bytes(line);
        expect(kept + Number(leftOut)).toBe(bytes(text));
        expect(short.split("bytes left out here")).toHaveLength(2);
      }
    },
  );

  // aegis-orchestrator, domain/step_output.rs: what its line says to a step,
  // and to a command on a host.
  const WORDS = [
    "AEGIS keeps the beginning and the end of a step's output and no copy of the rest; to keep all of it, write it to a file and keep that as an artifact.",
    "AEGIS keeps the beginning and the end of a command's output and no copy of the rest.",
  ];
  const line = (leftOut: number, words: string) =>
    `\n[${leftOut} bytes left out here. ${words}]\n`;

  it.each(WORDS)(
    "counts on from an output that the orchestrator cut with the words %j",
    (words) => {
      const first = `it began\n${"é".repeat(8_000)}`;
      const last = `${"─".repeat(16_000)}\n97 passed\n`;
      const cut = `${first}${line(70_000, words)}${last}`;
      const short = shortened(cut, 20_000);
      expect(jsonBytes(short)).toBeLessThanOrEqual(20_002);
      expect(short.split("bytes left out here")).toHaveLength(2);
      const [said, leftOut] = LINE.exec(short) ?? ["", ""];
      expect(said).toBe(line(Number(leftOut), words));
      expect(bytes(short) - bytes(said) + Number(leftOut)).toBe(
        bytes(first) + 70_000 + bytes(last),
      );
    },
  );

  it("counts on from an output that has several such lines", () => {
    const [step, command] = WORDS;
    const kept = ["a".repeat(9_000), "b".repeat(9_000), "c".repeat(40_000)];
    const cut = `${kept[0]}${line(10, command)}${kept[1]}${line(500, step)}${kept[2]}`;
    for (const most of [4_000, 45_000, 50_000]) {
      const short = shortened(cut, most);
      expect(jsonBytes(short)).toBeLessThanOrEqual(most + 2);
      let sum = bytes(short);
      for (const [said, leftOut] of short.matchAll(new RegExp(LINE, "g"))) {
        sum += Number(leftOut) - bytes(said);
      }
      expect(sum).toBe(bytes(kept.join("")) + 510);
    }
  });

  it("leaves a text that fits as it is", () => {
    expect(shortened("one\ntwo\n", 10)).toBe("one\ntwo\n");
  });
});

describe("fitted", () => {
  it("answers what fits itself", () => {
    const value = { A: ran("hi") };
    expect(fitted(value)).toBe(value);
  });

  it("shortens the long outputs alike and leaves the short ones", () => {
    const board = {
      A: ran(`${"a".repeat(MIB)}A ended`),
      B: ran(`${"b".repeat(3 * MIB)}B ended`, "short"),
      C: ran("short too"),
    };
    const sent = fitted(board, MIB);
    expect(jsonBytes(sent)).toBeLessThanOrEqual(MIB);
    expect(jsonBytes(sent)).toBeGreaterThan(0.99 * MIB);
    expect(sent.A.stdout.endsWith("A ended")).toBe(true);
    expect(sent.B.output.stdout.endsWith("B ended")).toBe(true);
    expect(Math.abs(sent.A.stdout.length - sent.B.stdout.length)).toBeLessThan(
      16,
    );
    expect(sent.B.stderr).toBe("short");
    expect(sent.C).toEqual(ran("short too"));
    // The run's own copy stays whole.
    expect(board.B.stdout).toHaveLength(3 * MIB + 7);
  });

  it("shortens any long text once the outputs are not what weighs", () => {
    const value = { A: ran("a".repeat(MIB)), answer: "z".repeat(3 * MIB) };
    const sent = fitted(value, MIB);
    expect(jsonBytes(sent)).toBeLessThanOrEqual(MIB);
    expect(sent.answer).toMatch(LINE);
  });
});

describe("once", () => {
  it("leaves each output in one place", () => {
    const parallel = {
      output: { a: { stdout: "1", stderr: "" }, b: { stdout: "2" } },
      results: [
        { name: "a", exit_code: 0, stdout: "1", stderr: "" },
        { name: "b", exit_code: 1, stdout: "other" },
      ],
    };
    expect(once({ A: ran("x", "y"), P: parallel })).toEqual({
      A: {
        status: "success",
        exit_code: 0,
        stdout: "x",
        stderr: "y",
        output: { exit_code: 0 },
      },
      P: {
        output: { a: {}, b: { stdout: "2" } },
        results: parallel.results,
      },
    });
  });

  // zaru-client, lib/glass-lab/types.ts `stepOutputsOf`: the execution page
  // reads a step's output at its result's root, or in `results`.
  it("leaves it where the execution page reads it", () => {
    const shown = (state: any) =>
      (state.results ?? [state]).map((s: any) => [s.stdout, s.stderr]);
    const sent = once({
      A: ran("x", "y"),
      P: {
        output: { a: { stdout: "1", stderr: "2" } },
        results: [{ name: "a", exit_code: 0, stdout: "1", stderr: "2" }],
      },
    }) as any;

    expect(shown(sent.A)).toEqual([["x", "y"]]);
    expect(shown(sent.P)).toEqual([["1", "2"]]);
  });
});

describe("keptSteps", () => {
  const step = (output: unknown) => ({
    tool_name: "writer",
    arguments: { output, score: 1 },
  });

  it("keeps short steps as they are", () => {
    expect(keptSteps([step('say "hi"')])).toEqual([
      {
        tool_name: "writer",
        arguments_json: JSON.stringify({ output: 'say "hi"', score: 1 }),
      },
    ]);
  });

  it("shortens long outputs, whatever they hold, and stays JSON", () => {
    const steps = [step('"'.repeat(MIB)), step("x".repeat(1.2 * MIB))];
    const kept = keptSteps(steps);
    expect(kept).toHaveLength(2);
    expect(jsonBytes(kept)).toBeLessThan(1.6 * MIB);
    for (const { arguments_json } of kept) {
      expect(JSON.parse(arguments_json).output).toMatch(LINE);
    }
  });

  it("leaves out the oldest steps where nothing can be shortened", () => {
    const numbers = Array.from({ length: 150_000 }, () => 1);
    const steps = [step(numbers), step(numbers), step(numbers), step("last")];
    const kept = keptSteps(steps);
    expect(kept).toHaveLength(2);
    expect(JSON.parse(kept[1].arguments_json).output).toBe("last");
    expect(keptSteps([step(Array(MIB).fill(1))])).toEqual([]);
  });
});

describe("lastPart", () => {
  it("is never half a character", () => {
    expect(lastPart("ab😀cd", 3)).toBe("cd");
    expect(lastPart("ab😀cd", 4)).toBe("😀cd");
    expect(lastPart("ab", 4)).toBe("ab");
  });
});

describe("SendingRoom", () => {
  it("keeps what one workflow task sends under a message's 4 MiB", () => {
    const room = new SendingRoom(() => ({ historyLength: 9, historySize: 0 }));
    const loud = ran("x".repeat(0.8 * MIB));
    let sent = 0;
    for (let i = 0; i < 100; i++) {
      const payload = room.fit(loud);
      expect(jsonBytes(payload)).toBeLessThanOrEqual(MOST_SENT);
      sent += jsonBytes(payload);
    }
    expect(sent).toBeLessThan(4 * MIB);
  });

  it("counts what is sent beside a value", () => {
    const room = new SendingRoom(() => ({ historyLength: 9, historySize: 0 }));
    const sent = room.fit(ran("x".repeat(2 * MIB)), MIB);
    expect(jsonBytes(sent) + MIB).toBeLessThanOrEqual(MOST_SENT);
  });

  /** A run's history that only a wait moves on, and what asked to wait. */
  const waiting = (mayWait = true) => {
    const history = { historyLength: 9, historySize: 0 };
    const waited: number[] = [];
    const next = {
      mayWait: (request: number) => {
        waited.push(request);
        return mayWait;
      },
      begun: async () => {
        history.historyLength++;
      },
    };
    return { room: new SendingRoom(() => history), history, next, waited };
  };

  it("lets a request wait for a workflow task with room for it", async () => {
    const { room, history, next, waited } = waiting();
    const request = { text: "x".repeat(1.4 * MIB) };
    expect(room.ask(request, next)).toBeUndefined();
    expect(room.ask(request, next)).toBeUndefined();
    expect(waited).toEqual([]);

    await room.ask(request, next);
    expect(waited).toEqual([3]);
    expect(history.historyLength).toBe(10);
    // It is counted in the task it waited for.
    expect(room.ask(request, next)).toBeUndefined();
    expect(room.ask(request, next)).toBeInstanceOf(Promise);
  });

  it("repeats a request that an older worker sent at once", () => {
    const { room, next, waited } = waiting(false);
    const request = { text: "x".repeat(1.4 * MIB) };
    for (let i = 0; i < 4; i++) {
      expect(room.ask(request, next)).toBeUndefined();
    }
    expect(waited).toEqual([3, 4]);
  });

  it("counts nothing for a request whose wait ends with an error", async () => {
    const { room, next } = waiting();
    const request = { text: "x".repeat(1.4 * MIB) };
    room.ask(request, next);
    room.ask(request, next);
    const ended = {
      ...next,
      begun: async () => {
        throw new Error("cancelled");
      },
    };
    await expect(room.ask(request, ended)).rejects.toThrow("cancelled");
    // What was free in this task still is.
    const small = { text: "x".repeat(0.15 * MIB) };
    expect(room.ask(small, next)).toBeUndefined();
  });

  it("refuses a request that no message takes", () => {
    const { room, next } = waiting();
    expect(() => room.ask({ text: "x".repeat(2 * MIB) }, next)).toThrow(
      `larger than ${2 * MIB} bytes`,
    );
  });

  it("keeps the longest run of loud steps under a history's 50 MiB", () => {
    const history = { historyLength: 0, historySize: 0 };
    const room = new SendingRoom(() => history);
    const loud = ran("x".repeat(0.8 * MIB));
    const add = (value: unknown) => {
      history.historyLength += 6;
      history.historySize += jsonBytes(value);
    };
    // A hundred states at most, each with its answer, failure and exit.
    for (let i = 0; i < 100; i++) {
      add(fitted(loud, room.answer()));
      add(room.fit({ stderr: loud.stdout }));
      add(room.fit(loud));
    }
    expect(history.historySize).toBeLessThan(45 * MIB);
    expect(room.answer()).toBeGreaterThanOrEqual(8 * KIB);
  }, 60_000);
});
