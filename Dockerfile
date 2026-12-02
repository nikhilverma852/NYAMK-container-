FROM node:22-slim

WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev
COPY . .

ENV PORT=8090
EXPOSE 8090

CMD ["node", "src/server.js"]
