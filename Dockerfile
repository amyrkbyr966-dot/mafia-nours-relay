FROM node:20-alpine

WORKDIR /app

COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund

COPY server.js probe_public_relay.js ./

ENV NODE_ENV=production
ENV HOST=0.0.0.0
ENV PORT=8080
ENV HOST_GRACE_MS=25000
ENV IDLE_CUTOFF_MS=45000
ENV PROXY_PING_MS=20000

USER node

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:' + (process.env.PORT || 8080) + '/health').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"

CMD ["node", "server.js"]