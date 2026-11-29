# Multi-stage build: compile from source in a full JDK + Gradle image,
# then copy only the finished jar into a small JRE-only runtime image.
# The build tools, Gradle cache and source code never reach the final image.

# ---- Stage 1: build ----
FROM gradle:8.14-jdk17 AS build
WORKDIR /src

COPY settings.gradle gradle.properties ./
COPY gradle ./gradle
COPY app ./app

# Build the fat jar (tests run in CI, not in the image build)
RUN gradle :app:jar --no-daemon

# ---- Stage 2: runtime ----
FROM eclipse-temurin:17-jre-alpine

# Run as an unprivileged user, not root: if the server is ever
# compromised, the attacker does not get root inside the container
RUN addgroup -S redis \
    && adduser -S -H -G redis redis \
    && mkdir /data \
    && chown redis:redis /data

COPY --from=build /src/app/build/libs/app.jar /app/app.jar

USER redis

# The server writes dump.rdb to its working directory. Making that a
# volume keeps the snapshot when the container is removed:
#   docker run -p 6379:6379 -v redis-data:/data redis-from-scratch
WORKDIR /data
VOLUME /data

# Expose Redis port
EXPOSE 6379

# Run the server
CMD ["java", "-jar", "/app/app.jar"]
