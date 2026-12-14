// Keeps the operator's own config/option-eval.json out of the tests. A test
// that loads the Pi extension in this process, or starts the Claude Code hook,
// would otherwise read that file and could call the backend it names.
//
// Importing this module points KAFKA_SRE_OPTION_EVAL_CONFIG at a file that is
// not there, which means the rules alone. A hook started with an environment
// of its own takes NO_OPTION_EVAL_ENV.

import { tmpdir } from "node:os";
import path from "node:path";

export const NO_OPTION_EVAL_CONFIG = path.join(tmpdir(), "kafka-sre-no-option-eval", "option-eval.json");
export const NO_OPTION_EVAL_ENV = Object.freeze({ KAFKA_SRE_OPTION_EVAL_CONFIG: NO_OPTION_EVAL_CONFIG });

process.env.KAFKA_SRE_OPTION_EVAL_CONFIG = NO_OPTION_EVAL_CONFIG;
