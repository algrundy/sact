FROM denoland/deno:2.5.2 AS build
WORKDIR /app
COPY services/deno/ /app/services/deno/
WORKDIR /app/services/deno
RUN deno compile --frozen --no-check --allow-net --allow-read --allow-write --allow-env --allow-run --allow-sys \
    --output /app/vbrowser /app/services/deno/playwright-target/main.ts

FROM mcr.microsoft.com/playwright:v1.60.0-noble
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
ENV TMPDIR=/dev/shm
COPY --from=build /app/vbrowser /usr/local/bin/vbrowser
EXPOSE 8084
ENTRYPOINT ["/usr/local/bin/vbrowser"]
