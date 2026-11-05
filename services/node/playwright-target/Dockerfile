FROM docker.io/library/node:22.23.4-bookworm-slim AS build
WORKDIR /app/services/node
ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1
COPY services/node/package.json services/node/package-lock.json ./
COPY services/node/http-target/package.json http-target/
COPY services/node/playwright-target/package.json playwright-target/
RUN npm ci --omit=dev --workspace playwright-target --no-audit --no-fund
COPY services/node/shared/ shared/
COPY services/node/playwright-target/ playwright-target/

# The browser image tag matches the locked playwright package version.
FROM mcr.microsoft.com/playwright:v1.60.0-noble
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
ENV TMPDIR=/dev/shm
ENV NODE_ENV=production
COPY --from=build /app/services/node /app/services/node
USER pwuser
EXPOSE 8084
ENTRYPOINT ["node", "/app/services/node/playwright-target/main.ts"]
