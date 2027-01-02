/**
 * Keeps what a run sends under Temporal's limits.
 *
 * Temporal refuses a payload larger than 2 MiB, a message larger than 4 MiB
 * and a history larger than 50 MiB, and the run then fails although its steps
 * did their work. The orchestrator keeps the beginning and the end of each
 * step's output, but a run's events, its answer and its blackboard carry the
 * outputs of all its steps together. So what is sent is shortened together:
 * the longest outputs first, and only by as much as is needed. A shortened
 * text has a line between its beginning and its end that says how much was
 * left out. What the run itself holds, and its templates read, is never
 * shortened here.
 *
 * Everything here depends on its arguments alone, as code that Temporal
 * replays must.
 */

const KIB = 1024;
const MIB = 1024 * KIB;

/** The most one payload may weigh as JSON, well under Temporal's 2 MiB. */
export const MOST_SENT = 1.5 * MIB;

/** The most one workflow task may send, under the 4 MiB of a message. */
const MOST_A_TASK = 3 * MIB;

/** The most one payload may weigh at all: Temporal refuses a larger one. */
const MOST_A_PAYLOAD = 2 * MIB;

/** What a run's history is kept under; Temporal ends a run at 50 MiB. */
const MOST_A_RUN = 40 * MIB;

/** What a payload may always weigh, however much was sent before it. */
const LEAST_SENT = 8 * KIB;

/** No text is cut below this, however much there is beside it. */
const LEAST_KEPT = 2 * KIB;

/**
 * What the line between the two ends says after the number, as the
 * orchestrator writes it (`domain/step_output.rs`): to a step, and to a
 * command on a host, which can keep no artifact.
 */
const OF_A_STEP =
  "AEGIS keeps the beginning and the end of a step's output and no copy of the rest; to keep all of it, write it to a file and keep that as an artifact.";
const OF_A_COMMAND =
  "AEGIS keeps the beginning and the end of a command's output and no copy of the rest.";

/** Such a line, with the number and the words it has. */
const LEFT_OUT = new RegExp(
  `\\n\\[(\\d{1,15}) bytes left out here\\. (${[OF_A_STEP, OF_A_COMMAND]
    .map((words) => words.replace(/\./g, "\\."))
    .join("|")})\\]\\n`,
  "g",
);

/** Room for that line. */
const LINE_ROOM = 256;

/** What the UTF-16 unit at `i` weighs in JSON written as UTF-8. */
function weight(text: string, i: number): number {
  const c = text.charCodeAt(i);
  if (c === 0x22 || c === 0x5c) return 2;
  if (c < 0x20) {
    return c === 0x08 || c === 0x09 || c === 0x0a || c === 0x0c || c === 0x0d
      ? 2
      : 6;
  }
  if (c < 0x80) return 1;
  if (c < 0x800) return 2;
  if (c >= 0xd800 && c <= 0xdfff) {
    const other = c < 0xdc00 ? text.charCodeAt(i + 1) : text.charCodeAt(i - 1);
    const paired =
      c < 0xdc00
        ? other >= 0xdc00 && other <= 0xdfff
        : other >= 0xd800 && other < 0xdc00;
    // Half of a character outside the first plane, or a lone surrogate, which JSON escapes.
    return paired ? 2 : 6;
  }
  return 3;
}

const utf8 = new TextEncoder();

/** The bytes of `text` in UTF-8. */
export function utf8Bytes(text: string): number {
  return utf8.encode(text).length;
}

/** What `text` weighs between the quotation marks of its JSON. */
function textWeight(text: string): number {
  return utf8Bytes(JSON.stringify(text)) - 2;
}

/** What `value` weighs as Temporal's JSON payload. */
export function jsonBytes(value: unknown): number {
  return utf8Bytes(JSON.stringify(value) ?? "");
}

/** Whether `i` lies between the two halves of one character. */
function insideACharacter(text: string, i: number): boolean {
  if (i <= 0 || i >= text.length) return false;
  const before = text.charCodeAt(i - 1);
  const after = text.charCodeAt(i);
  return (
    before >= 0xd800 && before < 0xdc00 && after >= 0xdc00 && after <= 0xdfff
  );
}

/** The longest beginning of `text` that weighs at most `most`. */
function beginning(text: string, most: number): string {
  let sum = 0;
  let to = 0;
  while (to < text.length) {
    sum += weight(text, to);
    if (sum > most) break;
    to++;
  }
  return text.slice(0, insideACharacter(text, to) ? to - 1 : to);
}

/** The longest end of `text` that weighs at most `most`. */
function end(text: string, most: number): string {
  let sum = 0;
  let from = text.length;
  while (from > 0) {
    sum += weight(text, from - 1);
    if (sum > most) break;
    from--;
  }
  return text.slice(insideACharacter(text, from) ? from + 1 : from);
}

/**
 * `text`, or its beginning and its end, weighing at most `most`. The line of
 * an earlier cut is kept whole or counted into the new one, so the numbers
 * stay true.
 */
export function shortened(text: string, most: number): string {
  if (textWeight(text) <= most) return text;
  const room = Math.max(most - LINE_ROOM, 0);
  const forFirst = Math.floor(room / 4);
  let head = beginning(text, forFirst).length;
  let tail = text.length - end(text, room - forFirst).length;
  let words = OF_A_STEP;
  let earlier = 0;
  let lines = 0;
  for (const found of text.matchAll(LEFT_OUT)) {
    const [line, bytes, said] = found;
    const from = found.index ?? 0;
    const to = from + line.length;
    // An output is a step's or a command's, and so are all its lines.
    words = said;
    if (from < tail && to > head) {
      head = Math.min(head, from);
      tail = Math.max(tail, to);
      earlier += Number(bytes);
      lines += utf8Bytes(line);
    }
  }
  const leftOut = earlier + utf8Bytes(text.slice(head, tail)) - lines;
  return `${text.slice(0, head)}\n[${leftOut} bytes left out here. ${words}]\n${text.slice(tail)}`;
}

type Fields = Record<string, unknown>;

function isFields(value: unknown): value is Fields {
  return (
    typeof value === "object" &&
    value !== null &&
    Object.getPrototypeOf(value) === Object.prototype
  );
}

/** The fields that hold what a step printed. */
const STREAMS: readonly string[] = ["stdout", "stderr"];

/**
 * A copy of `value` in which each step's result has its output once: a
 * ContainerRun's result has it at its root and under `output`, for templates
 * that read either, and a ParallelContainerRun's in `results` and under
 * `output`. It stays at the root and in `results`, where the execution page
 * reads it. Only for what no template reads.
 */
export function once(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(once);
  if (!isFields(value)) return value;
  const copy: Fields = {};
  for (const [key, field] of Object.entries(value)) copy[key] = once(field);
  if (!isFields(copy.output)) return copy;
  const output = without(copy.output, copy);
  if (Array.isArray(copy.results)) {
    for (const result of copy.results as unknown[]) {
      if (!isFields(result) || typeof result.name !== "string") continue;
      const same = output[result.name];
      if (isFields(same)) output[result.name] = without(same, result);
    }
  }
  copy.output = output;
  return copy;
}

/** `fields` without each stream that `kept` holds the same. */
function without(fields: Fields, kept: Fields): Fields {
  const rest = { ...fields };
  for (const stream of STREAMS) {
    if (typeof rest[stream] === "string" && rest[stream] === kept[stream]) {
      delete rest[stream];
    }
  }
  return rest;
}

/** Whether a text is one to shorten, by the field that holds it. */
type Which = (key: string) => boolean;
const stepOutputs: Which = (key) => STREAMS.includes(key);
const anyText: Which = () => true;

/** Calls `see` with every text in `value` that `which` names. */
function eachText(
  value: unknown,
  which: Which,
  see: (text: string) => void,
  key = "",
): void {
  if (typeof value === "string") {
    if (which(key)) see(value);
  } else if (Array.isArray(value)) {
    for (const item of value) eachText(item, which, see, key);
  } else if (isFields(value)) {
    for (const [name, field] of Object.entries(value)) {
      eachText(field, which, see, name);
    }
  }
}

/** A copy of `value` with each text that `which` names replaced as `by` says. */
function replaced(
  value: unknown,
  which: Which,
  by: ReadonlyMap<string, string>,
  key = "",
): unknown {
  if (typeof value === "string") {
    return which(key) ? (by.get(value) ?? value) : value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => replaced(item, which, by, key));
  }
  if (!isFields(value)) return value;
  return Object.fromEntries(
    Object.entries(value).map(([name, field]) => [
      name,
      replaced(field, which, by, name),
    ]),
  );
}

/**
 * `value`, which weighs `weighs`, with the texts that `which` names cut to one
 * common weight, the greatest with which it weighs at most `most`: a short
 * text stays whole.
 */
function cut(
  value: unknown,
  weighs: number,
  most: number,
  which: Which,
): unknown {
  const found = new Map<string, { times: number; weight: number }>();
  eachText(value, which, (text) => {
    const seen = found.get(text);
    if (seen) seen.times++;
    else found.set(text, { times: 1, weight: textWeight(text) });
  });
  const saved = (cap: number) => {
    let sum = 0;
    for (const { times, weight } of found.values()) {
      sum += times * Math.max(weight - cap, 0);
    }
    return sum;
  };
  let cap = LEAST_KEPT;
  let above = Math.max(most, cap + 1);
  while (above - cap > 1) {
    const middle = Math.floor((cap + above) / 2);
    if (weighs - saved(middle) <= most) cap = middle;
    else above = middle;
  }
  const by = new Map<string, string>();
  for (const [text, { weight }] of found) {
    if (weight > cap) by.set(text, shortened(text, cap));
  }
  return replaced(value, which, by);
}

/**
 * `value` as it may be sent: itself while it weighs at most `most`, else a
 * copy whose longest step outputs are shortened, and where those are not what
 * weighs, whose longest texts of any kind are.
 */
export function fitted<T>(value: T, most: number = MOST_SENT): T {
  let sent: unknown = value;
  for (const which of [stepOutputs, anyText]) {
    const weighs = jsonBytes(sent);
    if (weighs <= most) break;
    sent = cut(sent, weighs, most, which);
  }
  return sent as T;
}

/** One judged iteration of an agent. */
export interface JudgedStep {
  tool_name: string;
  arguments: { output: unknown; score: number };
}

/**
 * `steps` as they are kept to learn from, together at most {@link MOST_SENT}
 * and a little: the long outputs shortened, and where that is not enough the
 * oldest steps left out. Shortened first and written as JSON then, so each
 * stays whole. JSON inside JSON weighs at most twice as much, so they are held
 * to half.
 */
export function keptSteps(
  steps: JudgedStep[],
): Array<{ tool_name: string; arguments_json: string }> {
  const most = MOST_SENT / 2;
  let kept = fitted(steps, most);
  while (kept.length > 0 && jsonBytes(kept) > most) {
    kept = kept.slice(Math.ceil(kept.length / 2));
  }
  return kept.map((step) => ({
    tool_name: step.tool_name,
    arguments_json: JSON.stringify(step.arguments),
  }));
}

/** The last `most` UTF-16 units of `text`, never half a character. */
export function lastPart(text: string, most: number): string {
  const from = Math.max(text.length - most, 0);
  return text.slice(insideACharacter(text, from) ? from + 1 : from);
}

/** Where a run's history stands, as Temporal tells the workflow. */
export interface HistoryNow {
  historyLength: number;
  historySize: number;
}

/** How a request waits for a later workflow task of its run. */
export interface NextTask {
  /**
   * Whether the run's request number `request` may wait: a run repeats the
   * requests that an older worker sent as they were.
   */
  mayWait(request: number): boolean;
  /** Ends once a later workflow task has begun. */
  begun(): Promise<void>;
}

/**
 * What one run may still send. A payload gets at most half of what is left
 * for its workflow task and an eighth of what is left for its run, so many
 * loud steps, one after the other or side by side, never use either up.
 */
export class SendingRoom {
  private readonly now: () => HistoryNow;
  /** The workflow task `sent` counts for, by the history it began at. */
  private task = -1;
  private sent = 0;
  /** How many requests the run has made. */
  private requests = 0;

  constructor(now: () => HistoryNow) {
    this.now = now;
  }

  /** The most the next answer to the run, of a step or a child run, may weigh. */
  answer(): number {
    const left = MOST_A_RUN - this.now().historySize - this.sentNow();
    return Math.floor(Math.min(MOST_SENT, Math.max(left / 8, LEAST_SENT)));
  }

  /**
   * Counts what a step is asked for with. Where this workflow task has no
   * room left for it, it answers what to await before the request is sent, so
   * steps side by side are asked for in one task after the other. With room
   * there is nothing to await and no mark is left, so a run whose requests fit
   * keeps the history it always had.
   */
  ask(request: unknown, next: NextTask): Promise<void> | undefined {
    const weighs = jsonBytes(request);
    if (weighs > MOST_A_PAYLOAD) {
      throw new Error(
        `the step's request, with the run's input where the step gets it, is larger than ${MOST_A_PAYLOAD} bytes: it has ${weighs}`,
      );
    }
    this.requests++;
    if (this.takes(weighs)) return undefined;
    if (next.mayWait(this.requests)) return this.later(weighs, next);
    this.sent += weighs;
    return undefined;
  }

  private async later(weighs: number, next: NextTask): Promise<void> {
    do {
      await next.begun();
    } while (!this.takes(weighs));
  }

  /** Counts `weighs` bytes if this workflow task has room for them. */
  private takes(weighs: number): boolean {
    const sent = this.sentNow();
    if (sent > 0 && sent + weighs > MOST_A_TASK) return false;
    this.sent += weighs;
    return true;
  }

  /**
   * `value` as the run may send it next, in one payload with `beside` bytes
   * that {@link ask} has counted.
   */
  fit<T>(value: T, beside = 0): T {
    const task = Math.max((MOST_A_TASK - this.sentNow()) / 2, LEAST_SENT);
    const most = Math.min(this.answer() - beside, task);
    const sent = fitted(value, Math.max(most, LEAST_SENT));
    this.sent += jsonBytes(sent);
    return sent;
  }

  /** What this workflow task has sent so far. */
  private sentNow(): number {
    const { historyLength } = this.now();
    if (historyLength !== this.task) {
      this.task = historyLength;
      this.sent = 0;
    }
    return this.sent;
  }
}
