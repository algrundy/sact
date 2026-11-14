// Runs the real Vhttp `performHttp` once, for cross-repo archive checks.
// Usage: node tests/archive-probe.ts '<json {job, binding, target}>'
// Prints {status, final_url, sha256, archive} as JSON. Not a unit test.
import { createHash } from "node:crypto";
import { performHttp } from "../http-target/main.ts";

const { job, binding, target } = JSON.parse(process.argv[2] ?? "{}");
try {
  const capture = await performHttp(job, binding, target);
  console.log(JSON.stringify({
    status: capture.status,
    final_url: capture.final_url,
    sha256: createHash("sha256").update(capture.body).digest("hex"),
    archive: capture.archive ?? null,
  }));
} catch (error) {
  const e = error as { code?: string; message?: string };
  console.log(JSON.stringify({ error: e.code ?? String(error), message: e.message }));
  process.exitCode = 1;
}
