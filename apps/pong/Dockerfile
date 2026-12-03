# --- BUILD ---
FROM node:26-alpine AS build
WORKDIR /repo
COPY package.json package-lock.json ./
RUN npm ci
COPY nest-cli.json tsconfig.json ./
COPY libs ./libs
COPY apps/pong ./apps/pong
RUN npx nest build pong

# --- RUNTIME ---
FROM node:26-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /repo/dist/apps/pong ./dist
USER node
EXPOSE 3001
CMD ["node", "--enable-source-maps", "dist/main.js"]