// Drives the shared runtime with a target that always fails, so runtime
// tests never reach the network.
import { ServiceFailure } from "../shared/common.ts";
import { runService } from "../shared/server.ts";

await runService("vhttp", false, () => {
  throw new ServiceFailure(503, "backend_unavailable", true, "stub target");
});
