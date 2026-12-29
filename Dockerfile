FROM node:22-bookworm-slim

ENV NODE_ENV=production \
    PORT=3160

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts \
    && npm cache clean --force

COPY sql ./sql
COPY src ./src
COPY bin ./bin

USER node
EXPOSE 3160
CMD ["node", "src/index.js"]
