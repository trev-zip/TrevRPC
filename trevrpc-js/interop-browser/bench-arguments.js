// What the bench commands of the browsers (bench-cli.js) and of Node.js (interop-node/bench.js) read
// of their arguments alike: the options that describe the scenario, and what they say.
import { readDictionary, UsageError } from "./arguments.js";
import {
  ClientValidations,
  Compressions,
  KeyframeScale,
  LiveMaxSize,
  LiveScenarios,
  Payloads,
  StructuredScenarios,
  ValidationRuleSets,
  ValidationScenarios,
  VideoScenarios,
} from "./bench-lanes.js";

/** The longest --pause, a day, far longer than any window, as every bench client takes it. */
const MaxPauseSeconds = 86400;

/** The options that describe the scenario, for parseOptions(). */
export const ScenarioOptions = Object.freeze({
  scenario: { type: "string", default: "unary" },
  size: { type: "string", default: "64" },
  "metadata-size": { type: "string", default: "0" },
  concurrency: { type: "string", default: "1" },
  duration: { type: "string", default: "5" },
  warmup: { type: "string", default: "1" },
  messages: { type: "string", default: "100" },
  rate: { type: "string", default: "100" },
  pause: { type: "string", default: "1" },
  payload: { type: "string", default: "repeat" },
  compression: { type: "string", default: "none" },
  dictionary: { type: "string" },
  "slow-us": { type: "string", default: "0" },
  "timeline-ms": { type: "string", default: "0" },
  validation: { type: "string", default: "none" },
  "client-validation": { type: "string", default: "off" },
});

/**
 * What the values of ScenarioOptions say, as runBench() takes it, but for the dictionary (see
 * scenarioDictionary), or a UsageError when they describe no run. runner names what runs the
 * scenarios, all of which are in scenarios, with the modes in compressions.
 */
export function scenarioInput(values, { runner, scenarios, compressions }) {
  const { scenario, payload, compression, validation } = values;
  const clientValidation = values["client-validation"];
  if (!scenarios.includes(scenario)) {
    throw new UsageError(`${runner} runs ${scenarios.join(", ")}`);
  }
  if (!Payloads.includes(payload)) {
    throw new UsageError(`--payload must be one of ${Payloads.join(", ")}`);
  }
  if (LiveScenarios.includes(scenario) && payload !== "repeat") {
    throw new UsageError(`the ${scenario} scenario runs --payload repeat only`);
  }
  if (payload === "structured" && !StructuredScenarios.includes(scenario)) {
    throw new UsageError(`--payload structured runs ${StructuredScenarios.join(", ")}`);
  }
  const size = integer(values, "size", 0);
  if (VideoScenarios.includes(scenario) && size * KeyframeScale > LiveMaxSize) {
    throw new UsageError(
      `--size must be at most ${LiveMaxSize / KeyframeScale} for the ${scenario} scenario, ` +
        `whose keyframes are ${KeyframeScale} times as large`,
    );
  }
  if (!ValidationRuleSets.includes(validation)) {
    throw new UsageError(`--validation must be one of ${ValidationRuleSets.join(", ")}`);
  }
  if (!ClientValidations.includes(clientValidation)) {
    throw new UsageError(`--client-validation must be one of ${ClientValidations.join(", ")}`);
  }
  if (!ValidationScenarios.includes(scenario)) {
    if (validation !== "none") {
      throw new UsageError(`--validation ${validation} runs ${ValidationScenarios.join(", ")}`);
    }
    if (clientValidation !== "off") {
      throw new UsageError(
        `--client-validation ${clientValidation} runs ${ValidationScenarios.join(", ")}`,
      );
    }
  }
  if (!compressions.includes(compression)) {
    throw new UsageError(
      Object.hasOwn(Compressions, compression) && compressions.length === 1
        ? `${runner} does not compress`
        : `--compression must be one of ${compressions.join(", ")}`,
    );
  }
  const mode = Compressions[compression];
  if (mode.scenarios !== undefined && !mode.scenarios.includes(scenario)) {
    throw new UsageError(`--compression ${compression} runs ${mode.scenarios.join(", ")}`);
  }
  if (Boolean(mode.dictionary) !== (values.dictionary !== undefined)) {
    throw new UsageError(
      "--dictionary goes with the dictionary and stream-dictionary compression modes",
    );
  }
  return {
    scenario,
    size,
    metadataSize: integer(values, "metadata-size", 0),
    concurrency: integer(values, "concurrency", 1),
    messages: integer(values, "messages", 1),
    rate: positive(values, "rate"),
    pause: pauseSeconds(values),
    duration: seconds(values, "duration", false),
    warmup: seconds(values, "warmup", true),
    payload,
    compression,
    slowUs: integer(values, "slow-us", 0),
    timelineMs: integer(values, "timeline-ms", 0),
    validation,
    clientValidation,
  };
}

/** The file that --dictionary names in base64, as runBench() takes it, or undefined without one. */
export function scenarioDictionary({ dictionary }) {
  return readDictionary(dictionary).catch((error) => {
    throw new UsageError(`--dictionary: ${error.message}`, { cause: error });
  });
}

export function integer(values, name, least) {
  const value = Number(values[name]);
  if (!Number.isSafeInteger(value) || value < least) {
    throw new UsageError(`--${name} must be an integer of at least ${least}`);
  }
  return value;
}

function positive(values, name) {
  const value = Number(values[name]);
  if (!Number.isFinite(value) || value <= 0) {
    throw new UsageError(`--${name} must be a positive number`);
  }
  return value;
}

function pauseSeconds(values) {
  const value = Number(values.pause);
  if (!(value >= 0 && value <= MaxPauseSeconds)) {
    throw new UsageError(`--pause must be between 0 and ${MaxPauseSeconds} seconds`);
  }
  return value;
}

function seconds(values, name, zero) {
  const value = Number(values[name]);
  if (!Number.isFinite(value) || value < 0 || (!zero && value === 0)) {
    throw new UsageError(
      `--${name} must be a ${zero ? "non-negative" : "positive"} number of seconds`,
    );
  }
  return value;
}
