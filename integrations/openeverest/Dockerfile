# Built from integrations/openeverest/: docker build -t <image> .
FROM node:22-alpine AS ui
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json vite.config.ts ./
COPY src ./src
RUN mkdir -p backend/dist && npm run build

FROM golang:1.25.11-alpine AS backend
WORKDIR /src
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
COPY --from=ui /src/backend/dist/main.js ./dist/main.js
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /plugin-dbtrail .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=backend /plugin-dbtrail /plugin-dbtrail
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/plugin-dbtrail"]
