# --- BUILD ---
FROM node:26-alpine AS build
WORKDIR /repo
COPY package.json package-lock.json ./
RUN npm ci
COPY nest-cli.json tsconfig.json ./
COPY libs ./libs
COPY apps/ping ./apps/ping
RUN npx nest build ping

# --- RUNTIME ---
FROM node:26-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /repo/dist/apps/ping ./dist
USER node
EXPOSE 3000
CMD ["node", "--enable-source-maps", "dist/main.js"]