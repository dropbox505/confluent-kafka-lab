# =============================================================================
# Stage 1 — Dependency cache
#   Copy only pom.xml first so this layer is cached across source-only changes.
# =============================================================================
FROM maven:3.9.9-eclipse-temurin-21-alpine AS deps

WORKDIR /build

COPY pom.xml .
RUN mvn dependency:go-offline -q


# =============================================================================
# Stage 2 — Build & test
# =============================================================================
FROM deps AS build

# SKIP_TESTS=true when tests have already run in a CI pipeline stage.
# Default false preserves the original behaviour for local `docker build`.
ARG SKIP_TESTS=false

COPY src ./src

RUN mvn package -DskipTests=${SKIP_TESTS} -q \
    && mv target/account-lab-*.jar target/app.jar


# =============================================================================
# Stage 3 — Runtime (minimal JRE image)
# =============================================================================
FROM eclipse-temurin:21-jre-alpine AS runtime

# ── Security: upgrade Alpine packages to pick up latest CVE fixes ─────────────
RUN apk upgrade --no-cache

# ── Security: run as non-root ─────────────────────────────────────────────────
RUN addgroup -S appgroup && adduser -S appuser -G appgroup

# ── App directory ─────────────────────────────────────────────────────────────
WORKDIR /app
RUN chown appuser:appgroup /app

# ── Copy only the fat JAR from the build stage ────────────────────────────────
COPY --from=build --chown=appuser:appgroup /build/target/app.jar app.jar

USER appuser

# ── Ports ─────────────────────────────────────────────────────────────────────
EXPOSE 8080

# ── JVM tuning ────────────────────────────────────────────────────────────────
ENV JAVA_OPTS="\
  -XX:+UseContainerSupport \
  -XX:MaxRAMPercentage=75.0 \
  -XX:InitialRAMPercentage=50.0 \
  -XX:+ExitOnOutOfMemoryError \
  -Djava.security.egd=file:/dev/./urandom \
  -Dspring.output.ansi.enabled=NEVER"

# ── Health check (uses Spring Boot Actuator liveness probe) ───────────────────
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD wget -qO- http://localhost:8080/actuator/health/liveness || exit 1

# ── Entrypoint ────────────────────────────────────────────────────────────────
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
