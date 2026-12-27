import { UsageError } from "./arguments.js";
import { ScenarioNames } from "./names.js";

/** The scenarios a --scenarios list names, every one without it; throws a UsageError otherwise. */
export function parseScenarios(list) {
  if (list === undefined) {
    return [...ScenarioNames];
  }
  const names = list.split(",");
  for (const name of names) {
    if (!ScenarioNames.includes(name)) {
      throw new UsageError(`--scenarios: unknown scenario ${JSON.stringify(name)}`);
    }
  }
  return ScenarioNames.filter((name) => names.includes(name));
}
