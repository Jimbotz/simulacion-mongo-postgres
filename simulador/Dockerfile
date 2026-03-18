# ──────────────────────────────────────────────────────────────
#  ETAPA 1 — Builder
# ──────────────────────────────────────────────────────────────
FROM rust:1.88-slim-bookworm AS builder

WORKDIR /build

# Aumentar reintentos y timeout de red para crates.io
ENV CARGO_NET_RETRY=10
ENV CARGO_HTTP_TIMEOUT=120
ENV CARGO_HTTP_CHECK_REVOKE=false

# Instalar dependencias del sistema (OpenSSL requerido por driver MongoDB)
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    ca-certificates \
    && update-ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Copiar manifiestos. Cargo.lock* acepta que no exista aún.
COPY Cargo.toml ./
COPY Cargo.lock* ./

# Truco de caché: compilar dependencias con un main vacío primero.
# Si las dependencias no cambian, Docker reutiliza esta capa.
RUN mkdir -p src && echo "fn main() {}" > src/main.rs
RUN cargo build --release
RUN rm -rf src

# Copiar código real y recompilar solo el crate raíz
COPY src ./src
RUN touch src/main.rs
RUN cargo build --release

# ──────────────────────────────────────────────────────────────
#  ETAPA 2 — Runtime (imagen mínima, sin Rust)
# ──────────────────────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime

WORKDIR /app

RUN apt-get update && apt-get install -y \
    libssl3 \
    ca-certificates \
    bash \
    && rm -rf /var/lib/apt/lists/*

# Solo copiamos el binario compilado
COPY --from=builder /build/target/release/simulador /app/simulador

# Al terminar los 5 min el contenedor queda vivo para inspección:
# docker exec -it simulador_carga bash
CMD ["/bin/bash", "-c", "/app/simulador; echo '✅ Simulador finalizado. Contenedor en espera.'; tail -f /dev/null"]