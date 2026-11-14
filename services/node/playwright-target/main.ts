import { realpathSync } from "node:fs";
import process from "node:process";
import { pathToFileURL } from "node:url";
import { chromium } from "playwright";
import {
  type Binding,
  type Capture,
  type FetchJob,
  type Resource,
  ServiceFailure,
  targetUrl,
  validatePath,
} from "../shared/common.ts";
import { runService } from "../shared/server.ts";

export async function performBrowser(
  job: FetchJob,
  binding: Binding,
  target: Resource,
  signal?: AbortSignal,
): Promise<Capture> {
  const url = targetUrl(target, job, binding);
  const browser = await chromium.launch({
    headless: true,
    timeout: binding.timeout_ms,
    ...(target.proxy_url
      ? {
        proxy: {
          server: target.proxy_url,
          // Vproxy answers 407 with a Basic challenge; Chromium replies.
          ...(target.proxy_token
            ? { username: "runner", password: target.proxy_token }
            : {}),
        },
      }
      : {}),
  });
  const abort = () => {
    void browser.close();
  };
  signal?.addEventListener("abort", abort, { once: true });
  try {
    const context = await browser.newContext({
      userAgent: binding.user_agent,
      extraHTTPHeaders: target.headers,
      ignoreHTTPSErrors: false,
      serviceWorkers: "block",
    });
    try {
      await context.routeWebSocket("**/*", (route) => route.close());
      await context.route("**/*", (route) => {
        const request = route.request();
        const requested = new URL(request.url());
        if (requested.origin !== url.origin) return route.abort();
        if (request.isNavigationRequest()) {
          try {
            validatePath(requested.pathname, binding.allowed_paths);
          } catch {
            return route.abort();
          }
        }
        return route.continue();
      });
      const page = await context.newPage();
      const response = await page.goto(url.toString(), {
        waitUntil: "domcontentloaded",
        timeout: binding.timeout_ms,
      });
      if (!response) {
        throw new ServiceFailure(
          503,
          "backend_unavailable",
          true,
          "page did not respond",
        );
      }
      if (job.wait_for_selector) {
        await page.waitForSelector(job.wait_for_selector, {
          timeout: binding.timeout_ms,
        });
      }
      const finalUrl = new URL(page.url());
      if (finalUrl.origin !== url.origin) {
        throw new ServiceFailure(
          403,
          "forbidden",
          false,
          "page left the target origin",
        );
      }
      validatePath(finalUrl.pathname, binding.allowed_paths);
      if (response.status() === 429 || response.status() >= 500) {
        throw new ServiceFailure(
          503,
          "backend_unavailable",
          true,
          "page is temporarily unavailable",
        );
      }
      const body = new TextEncoder().encode(await page.content());
      if (body.length > binding.maximum_output_bytes) {
        throw new ServiceFailure(
          400,
          "result_too_large",
          false,
          "page exceeds binding limit",
        );
      }
      return {
        status: response.status(),
        final_url: finalUrl.toString(),
        content_type: "text/html; charset=utf-8",
        body,
      };
    } finally {
      await context.close();
    }
  } catch (error) {
    if (error instanceof ServiceFailure) throw error;
    if (String(error).includes("Timeout")) {
      throw new ServiceFailure(
        504,
        "operation_timeout",
        true,
        "page timed out",
      );
    }
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "page capture failed",
    );
  } finally {
    signal?.removeEventListener("abort", abort);
    await browser.close();
  }
}

if (
  process.argv[1] &&
  pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url
) await runService("vbrowser", true, performBrowser);
