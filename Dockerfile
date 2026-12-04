# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Native AOT needs the platform linker, clang, and zlib headers.
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

COPY NuGet.Config ./
COPY MiniInflux/MiniInflux.csproj MiniInflux/
COPY MiniInflux.Engine/MiniInflux.Engine.csproj MiniInflux.Engine/
ARG TARGETARCH
RUN case "$TARGETARCH" in amd64) rid=linux-x64 ;; arm64) rid=linux-arm64 ;; *) exit 1 ;; esac \
    && printf '%s' "$rid" > /tmp/mini-rid \
    && dotnet restore MiniInflux/MiniInflux.csproj -r "$rid"

COPY MiniInflux/ MiniInflux/
COPY MiniInflux.Engine/ MiniInflux.Engine/
RUN dotnet publish MiniInflux/MiniInflux.csproj \
    -c Release \
    -r "$(cat /tmp/mini-rid)" \
    --self-contained true \
    --no-restore \
    -o /app/publish

FROM mcr.microsoft.com/dotnet/runtime-deps:10.0
WORKDIR /app

RUN adduser --disabled-password --gecos '' appuser \
    && mkdir /app/data \
    && chown -R appuser:appuser /app

# Mount the parent so the data directory and its restore siblings are on the same filesystem.
ENV MINI_INFLUX_DATA=/app/data/instance
ENV DOTNET_RUNNING_IN_CONTAINER=true
ENV DOTNET_ENVIRONMENT=Production

EXPOSE 8086 8087
VOLUME ["/app/data"]

COPY --from=build --chown=appuser:appuser /app/publish/ ./
COPY --chmod=755 scripts/docker-entrypoint.sh ./

USER appuser

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["./docker-entrypoint.sh", "--healthcheck"]

ENTRYPOINT ["./docker-entrypoint.sh"]
