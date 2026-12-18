FROM golang:1.26.12-alpine3.24 AS builder
ENV GO111MODULE=on
RUN apk add git
WORKDIR /workspace
COPY . .
ARG KCPTUN_VERSION
RUN version="$(sh ./build-version.sh)" && \
	CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags "-X main.VERSION=$version -s -w" -o /client ./client && \
	CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags "-X main.VERSION=$version -s -w" -o /server ./server

FROM alpine:3.24
LABEL org.opencontainers.image.source="https://github.com/smithwhere/kcptun" \
      org.opencontainers.image.authors="xtaci <daniel820313@gmail.com>"
RUN apk add --no-cache iptables
COPY --from=builder /client /bin
COPY --from=builder /server /bin
EXPOSE 29900/udp
EXPOSE 12948
