# --- BUILD ---
FROM node:26-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build

# --- RUNTIME ---
FROM nginx:1.29-alpine
ENV PONG_API_URL=http://pong:3001
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist/pong-web/browser /usr/share/nginx/html
EXPOSE 80