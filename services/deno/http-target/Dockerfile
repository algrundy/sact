FROM denoland/deno:2.5.2 AS build
WORKDIR /app
COPY services/deno/ /app/services/deno/
WORKDIR /app/services/deno
RUN deno compile --frozen --no-check --allow-net --allow-read --allow-env \
    --output /app/vhttp /app/services/deno/http-target/main.ts

FROM denoland/deno:2.5.2
COPY --from=build /app/vhttp /usr/local/bin/vhttp
EXPOSE 8083
ENTRYPOINT ["/usr/local/bin/vhttp"]
