FROM docker.io/library/node:22.23.4-bookworm-slim AS build
WORKDIR /app/services/node
COPY services/node/package.json services/node/package-lock.json ./
COPY services/node/http-target/package.json http-target/
COPY services/node/playwright-target/package.json playwright-target/
RUN npm ci --omit=dev --workspace http-target --no-audit --no-fund
COPY services/node/shared/ shared/
COPY services/node/http-target/ http-target/

FROM docker.io/library/node:22.23.4-bookworm-slim
ENV NODE_ENV=production
COPY --from=build /app/services/node /app/services/node
USER node
EXPOSE 8083
ENTRYPOINT ["node", "/app/services/node/http-target/main.ts"]
