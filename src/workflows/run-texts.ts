/**
 * The texts one run renders from its templates, and what it keeps of them.
 */
import * as workflow from "@temporalio/workflow";

import { jsonBytes } from "../step-outputs.js";
import {
  renderWithinLimits,
  TemplateRefused,
  TemplateUse,
} from "./templates.js";
import type { TemplateHelpers } from "./templates.js";

const MIB = 1024 * 1024;

/** The most a transition's `feedback:` may weigh: it goes from state to state. */
export const MOST_FEEDBACK = MIB;
/** The most one `update_blackboard` state may write. */
const MOST_WRITTEN = MIB;
/** The most the `update_blackboard` states of a run may keep together. */
const MOST_KEPT = 8 * MIB;

export class RunTexts {
  /** How many texts were over a limit so far. */
  private refusals = 0;
  /** What each key the run's states wrote weighs. */
  private readonly kept = new Map<string, number>();

  /** `template` rendered with `context` and, beside the helpers every template
   *  has, `helpers`; counted for `use`. */
  render(
    template: string,
    context: unknown,
    noEscape: boolean,
    use: TemplateUse,
    helpers?: TemplateHelpers,
  ): string {
    try {
      return renderWithinLimits(template, context, noEscape, use, helpers);
    } catch (err) {
      if (!(err instanceof TemplateRefused) || this.refuses(use)) throw err;
      return renderWithinLimits(
        template,
        context,
        noEscape,
        new TemplateUse(0, false),
        helpers,
      );
    }
  }

  /** Counts the values a state writes to the blackboard, before it does. */
  keep(values: Record<string, string>): void {
    let written = 0;
    for (const [key, value] of Object.entries(values)) {
      const weighs = jsonBytes(key) + jsonBytes(value);
      written += weighs;
      this.kept.set(key, weighs);
    }
    let kept = 0;
    for (const weighs of this.kept.values()) kept += weighs;
    if (written <= MOST_WRITTEN && kept <= MOST_KEPT) return;
    if (!this.refuses()) return;
    throw new TemplateRefused(
      written > MOST_WRITTEN
        ? `update_blackboard writes more than ${MOST_WRITTEN} bytes in one state`
        : `the run's update_blackboard states keep more than ${MOST_KEPT} bytes`,
    );
  }

  /**
   * Whether a text over a limit is refused. Temporal replays a run on the
   * worker that takes it over, and an older worker went on with such a text:
   * refusing it there would leave the run standing still. So what was already
   * done is repeated as it was, and only what comes after it is refused. A
   * run whose texts are within the limits asks for no mark. The mark has the
   * refusal's number, as one shared by the whole run would be found at its
   * first refusals too, once a later one had left it.
   *
   * Texts that are used together are refused together: once one of `use` is
   * over a limit, each later one meets that same refusal. So they keep its
   * number while they are repeated, and one long text among a step's texts
   * counts once. With a number of their own, the texts beside a repeated one
   * would ask for marks the older worker's step never had.
   */
  private refuses(use?: TemplateUse): boolean {
    if (use?.repeatedAs === undefined) this.refusals += 1;
    const number = use?.repeatedAs ?? this.refusals;
    const refused = workflow.patched(`templates-within-limits:${number}`);
    if (!refused && use) use.repeatedAs = number;
    return refused;
  }
}
