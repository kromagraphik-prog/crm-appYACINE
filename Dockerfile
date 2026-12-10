# Dockerfile minimaliste pour Coolify
FROM node:22-slim
WORKDIR /app

# curl pour le healthcheck ; nettoie le cache apt pour réduire l'image
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/*

# Polices Poppins (servies par l'app) — installation isolée
RUN mkdir -p /app/fonts \
 && cd /app/fonts \
 && npm init -y \
 && npm install --no-audit --no-fund @fontsource/poppins

# Dépendances applicatives (pg pour PostgreSQL, redis pour le cache optionnel)
COPY package.json /app/package.json
RUN npm install --no-audit --no-fund --omit=dev

# Code applicatif (copié depuis le contexte de build)
COPY server.mjs /app/server.mjs
COPY index.html /app/index.html

ENV NODE_NO_WARNINGS=1 PORT=3000

# Validation syntaxique au build
RUN node --check /app/server.mjs

VOLUME /data
EXPOSE 3000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s \
  CMD curl -fs http://localhost:3000/health || exit 1

CMD ["node", "/app/server.mjs"]
