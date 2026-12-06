// Node 22 and later treat `node --test tests/` as a module path and look for
// this file. Importing the suite here is what makes that command run the tests.
// Node 20 walks the directory and only executes *.test.mjs, so it ignores this
// file. Add every new test file to the list below.
import "./briefs.test.mjs";
import "./auto-brief.test.mjs";
import "./bundle.test.mjs";
import "./channels.test.mjs";
import "./checks.test.mjs";
import "./ci.test.mjs";
import "./cli.test.mjs";
import "./connect.test.mjs";
import "./cron-tick.test.mjs";
import "./dashboard.test.mjs";
import "./debug.test.mjs";
import "./dig.test.mjs";
import "./disk.test.mjs";
import "./docs.test.mjs";
import "./drift-gate.test.mjs";
import "./environments.test.mjs";
import "./features.test.mjs";
import "./findings.test.mjs";
import "./gate-followup.test.mjs";
import "./gate-hook.test.mjs";
import "./gate-extension.test.mjs";
import "./journal.test.mjs";
import "./k8s.test.mjs";
import "./knowledge-page.test.mjs";
import "./llm.test.mjs";
import "./lock.test.mjs";
import "./loops.test.mjs";
import "./memory.test.mjs";
import "./models.test.mjs";
import "./notes.test.mjs";
import "./pi-web.test.mjs";
import "./policy.test.mjs";
import "./runbooks.test.mjs";
import "./schedule.test.mjs";
import "./skills-layout.test.mjs";
import "./slack.test.mjs";
import "./state-brief.test.mjs";
import "./slack-source.test.mjs";
import "./style.test.mjs";
import "./triage.test.mjs";
import "./verifier.test.mjs";
import "./verifier-overlay.test.mjs";
import "./verifier-repair.test.mjs";
import "./verifier-repair-hooks.test.mjs";
