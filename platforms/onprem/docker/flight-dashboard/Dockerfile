FROM node:22.22.0-alpine3.23 AS build
WORKDIR /app
COPY projects/flight_ops_intelligence/dashboard/package.json projects/flight_ops_intelligence/dashboard/package-lock.json ./
RUN npm ci
COPY projects/flight_ops_intelligence/dashboard/ ./
RUN npm run build

FROM nginx:1.28.2-alpine3.23
COPY platforms/onprem/docker/flight-dashboard/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
USER nginx
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --retries=10 CMD wget -q -O - http://127.0.0.1:8080/healthz || exit 1
