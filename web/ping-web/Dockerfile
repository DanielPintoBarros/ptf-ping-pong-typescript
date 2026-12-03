# Image for the ping front end. Build context = web/ping-web.
#   docker build -t ping-web web/ping-web

# --- BUILD ---
FROM node:26-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build

# --- RUNTIME ---
FROM nginx:1.29-alpine
# The nginx image substitutes ${PING_API_URL} in the template when the container starts.
ENV PING_API_URL=http://ping:3000
COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80