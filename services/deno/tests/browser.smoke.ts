import { performBrowser } from "../playwright-target/main.ts";

const server = Deno.serve(
  { hostname: "127.0.0.1", port: 0 },
  () =>
    new Response("<html><main>Browser captured</main></html>", {
      headers: { "content-type": "text/html" },
    }),
);
try {
  const port = (server.addr as Deno.NetAddr).port;
  const capture = await performBrowser(
    {
      schema_version: 1,
      path: "/research/address/example",
      wait_for_selector: "main",
    },
    {
      input_contract: "target-job-v1",
      output_contract: "target-capture-v1",
      target_connection_id: "target",
      store_connection_id: "store",
      store_id: "primary",
      bucket: "valle-objects",
      input_prefix: "targets/jobs",
      output_prefix: "targets/captures",
      allowed_paths: ["/research/"],
      methods: ["GET"],
      user_agent: "ValleBrowserTest/0.1",
      maximum_input_bytes: 65536,
      maximum_output_bytes: 2097152,
      timeout_ms: 10000,
    },
    {
      schema_version: 1,
      resource_id: "target",
      kind: "http_target",
      base_url: `http://127.0.0.1:${port}`,
      allow_http: true,
    },
  );
  if (
    capture.status !== 200 ||
    !new TextDecoder().decode(capture.body).includes("Browser captured")
  ) {
    throw new Error("browser did not capture fixture page");
  }
  console.log("browser fixture captured", capture.body.length, "bytes");
} finally {
  await server.shutdown();
}
