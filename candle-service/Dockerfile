# syntax=docker/dockerfile:1
# Multi-stage like the gateway's: build with Maven on JDK 21, run on a JRE.

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
# The pom selects a JDK 21 toolchain; register the image's own JDK as that toolchain.
RUN printf '%s\n' \
    '<?xml version="1.0" encoding="UTF-8"?>' \
    '<toolchains xmlns="http://maven.apache.org/TOOLCHAINS/1.1.0">' \
    '  <toolchain>' \
    '    <type>jdk</type>' \
    '    <provides><version>21</version></provides>' \
    "    <configuration><jdkHome>$JAVA_HOME</jdkHome></configuration>" \
    '  </toolchain>' \
    '</toolchains>' > /opt/toolchains.xml
ENV MAVEN_ARGS="-t /opt/toolchains.xml"
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline
COPY src ./src
# CI runs the full suite (unit + Testcontainers) before building; the image build skips it.
ARG SKIP_TESTS=false
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q clean package -DskipITs -Dmaven.test.skip=${SKIP_TESTS}

FROM eclipse-temurin:21-jre-alpine AS runtime
RUN addgroup -S candles && adduser -S -G candles candles
WORKDIR /app
COPY --from=build --chown=candles:candles /build/target/candle-service.jar app.jar
USER candles
EXPOSE 8080

# Sized for the 1 GB instance, next to the gateway and Redpanda. A small fixed heap: the
# working set is about an hour of candles (a few thousand trade ids per symbol). C1 only
# (TieredStopAtLevel=1): at tens of trades a second the C2 compiler costs more memory than
# it saves CPU.
ENV JAVA_OPTS="\
-Xms16m -Xmx40m \
-XX:+UseSerialGC \
-XX:MaxMetaspaceSize=48m \
-XX:ReservedCodeCacheSize=24m \
-XX:TieredStopAtLevel=1 \
-Xss512k \
-XX:+ExitOnOutOfMemoryError \
-Duser.timezone=UTC"

HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --retries=3 \
    CMD wget -qO- http://localhost:8080/health || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
