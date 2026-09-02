FROM node:24-bookworm-slim@sha256:ba849c60be29959425b8734d57b8b4b7d56f98edd9504c9af091d5281095a71e AS builder
ARG BLACKBEAR_SOURCE_URL=https://github.com/Qwmxjk0/blackbear
ENV VITE_BLACKBEAR_SOURCE_URL=$BLACKBEAR_SOURCE_URL
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
COPY web/apps/community-console/package.json apps/community-console/package.json
RUN npm ci
COPY web/apps/community-console apps/community-console
RUN npm run build --workspace=@blackbear/community-console

FROM nginx:1.29-alpine@sha256:5616878291a2eed594aee8db4dade5878cf7edcb475e59193904b198d9b830de
LABEL org.opencontainers.image.source="https://github.com/Qwmxjk0/blackbear" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
# Refresh security fixes within the pinned Alpine release; the shipped image
# digest records the resulting package set and is scanned before promotion.
RUN apk upgrade --no-cache
COPY deploy/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=builder /src/web/apps/community-console/dist /usr/share/nginx/html
COPY LICENSE /usr/share/licenses/blackbear/LICENSE
EXPOSE 80
STOPSIGNAL SIGQUIT
