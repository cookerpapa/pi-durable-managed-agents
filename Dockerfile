FROM node:24.18.0-bookworm-slim@sha256:6f7b03f7c2c8e2e784dcf9295400527b9b1270fd37b7e9a7285cf83b6951452d AS web
WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY web ./web
RUN npm run build

FROM node:24.18.0-bookworm-slim@sha256:6f7b03f7c2c8e2e784dcf9295400527b9b1270fd37b7e9a7285cf83b6951452d
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund
COPY src ./src
COPY --from=web /app/web/dist ./web/dist
COPY LICENSE-PI-DURABLE ./
RUN chmod -R a+rX ./src package.json LICENSE-PI-DURABLE
USER node
ENV PMA_LIVENESS_PORT=8319
HEALTHCHECK --interval=15s --timeout=3s --retries=3 --start-period=30s CMD ["node", "-e", "fetch('http://127.0.0.1:'+process.env.PMA_LIVENESS_PORT).then(r=>process.exit(r.status===204?0:1))"]
ENTRYPOINT ["node", "src/main.ts"]
CMD ["worker"]
