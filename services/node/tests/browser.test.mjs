import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { chromium } from "playwright";
import { performBrowser } from "../playwright-target/main.ts";

// Headless launches use chromium-headless-shell, so probe a real launch.
const installed = await chromium.launch({ headless: true }).then(
  async (browser) => {
    await browser.close();
    return true;
  },
  () => false,
);

const binding = {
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
};

test(
  "browser captures a local fixture page within its origin and path",
  { skip: !installed && "Playwright Chromium is not installed" },
  async () => {
    const seen = [];
    const server = createServer((request, response) => {
      seen.push(request.url + " " + request.headers["user-agent"]);
      if (request.url === "/research/away") {
        response.writeHead(302, { location: "/admin" });
        response.end();
        return;
      }
      response.writeHead(200, { "content-type": "text/html" });
      response.end("<html><main>Browser captured</main></html>");
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const target = {
        schema_version: 1,
        resource_id: "target",
        kind: "http_target",
        base_url: `http://127.0.0.1:${server.address().port}`,
        allow_http: true,
      };
      const capture = await performBrowser(
        {
          schema_version: 1,
          path: "/research/address/example",
          wait_for_selector: "main",
        },
        binding,
        target,
      );
      assert.equal(capture.status, 200);
      assert.match(new TextDecoder().decode(capture.body), /Browser captured/);
      assert.ok(seen[0].endsWith("ValleBrowserTest/0.1"));

      // Redirect hops bypass the route guard, so the browser does request
      // /admin; only the final-URL check refuses the capture. This matches
      // the Deno target and is a known gap, not a guarantee.
      await assert.rejects(
        performBrowser(
          { schema_version: 1, path: "/research/away" },
          binding,
          target,
        ),
        { code: "forbidden" },
      );

      await assert.rejects(
        performBrowser(
          { schema_version: 1, path: "/research/address/example" },
          { ...binding, maximum_output_bytes: 8 },
          target,
        ),
        { code: "result_too_large" },
      );
    } finally {
      server.close();
    }
  },
);
