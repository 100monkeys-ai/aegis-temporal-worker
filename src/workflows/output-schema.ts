/**
 * Whether a workflow's output fits the `output_schema` its author declared
 * (AEGIS ADR-015 D4, ADR-092 D11).
 *
 * The schema is the declared subset of JSON Schema: `type`, `properties`,
 * `required`, `items`, `enum` of plain values and a closed `additionalProperties`. Any other
 * keyword holds the output to nothing, `pattern` and `$ref` among them: the
 * check runs on the thread that all runs share, so its work is bounded
 * whatever the schema says. It reads no clock, as code that Temporal replays
 * must not.
 */

/** How many values, names and enum entries one check may look at. */
export const MAX_CHECKS = 1_000_000;

type Fields = Record<string, unknown>;

function isFields(value: unknown): value is Fields {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** Whether `value` is of `type`; true for a type the subset does not have. */
function isOfType(type: string, value: unknown): boolean {
  switch (type) {
    case "string":
    case "boolean":
      return typeof value === type;
    case "integer":
      return Number.isInteger(value);
    case "number":
      return Number.isFinite(value);
    case "object":
      return isFields(value);
    case "array":
      return Array.isArray(value);
    default:
      return true;
  }
}

/**
 * The first thing in `output` that does not fit `schema`, as a sentence that
 * names its place, or undefined when all of it fits. The value that stands
 * there is not quoted: it comes from the run's steps and may hold a secret,
 * while the sentence is kept as the run's error.
 */
export function misfit(schema: unknown, output: unknown): string | undefined {
  let checks = 0;
  const over = (more: number) => (checks += more) > MAX_CHECKS;
  const tooLarge = "the output is too large to be checked";

  const look = (
    node: unknown,
    value: unknown,
    place: string,
  ): string | undefined => {
    if (over(1)) return tooLarge;
    if (!isFields(node)) return undefined;
    const at = place === "" ? "the output" : place;

    if (typeof node.type === "string" && !isOfType(node.type, value)) {
      return `${at} is not of type ${node.type}`;
    }
    if (Array.isArray(node.enum)) {
      if (over(node.enum.length)) return tooLarge;
      // An enum with a list or an object in it holds the output to nothing.
      const fits = (entry: unknown) =>
        entry === value || (entry !== null && typeof entry === "object");
      if (!node.enum.some(fits)) {
        return `${at} is none of the values its enum names`;
      }
    }

    if (Array.isArray(value)) {
      if (!isFields(node.items)) return undefined;
      for (let i = 0; i < value.length; i++) {
        const found = look(node.items, value[i], `${place}/${i}`);
        if (found) return found;
      }
      return undefined;
    }
    if (!isFields(value)) return undefined;

    if (Array.isArray(node.required)) {
      if (over(node.required.length)) return tooLarge;
      for (const name of node.required as unknown[]) {
        if (typeof name === "string" && !Object.hasOwn(value, name)) {
          return `${at} has no "${name}", which is required`;
        }
      }
    }
    const properties = isFields(node.properties) ? node.properties : {};
    for (const [name, property] of Object.entries(properties)) {
      if (over(1)) return tooLarge;
      if (!Object.hasOwn(value, name)) continue;
      const found = look(property, value[name], `${place}/${name}`);
      if (found) return found;
    }
    if (node.additionalProperties === false) {
      const names = Object.keys(value);
      if (over(names.length)) return tooLarge;
      if (names.some((name) => !Object.hasOwn(properties, name))) {
        return `${at} has a property its schema does not declare`;
      }
    }
    return undefined;
  };

  return look(schema, output, "");
}
