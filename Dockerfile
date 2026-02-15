FROM eclipse-temurin:21-jdk AS builder
WORKDIR /app
COPY MiniRedisServer.java .
RUN javac MiniRedisServer.java

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=builder /app/*.class /app/

EXPOSE 6379

# Defaults can be overridden with `docker run ... --port ... --dir ...`
CMD ["java", "-cp", "/app", "MiniRedisServer", "--port", "6379", "--threads", "32", "--dir", "/data", "--aof", "appendonly.aof", "--maxkeys", "100000", "--log", "server.log"]
