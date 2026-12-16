# syntax=docker/dockerfile:1
FROM maven:3.8-jdk-8 AS build

WORKDIR /build
COPY pom.xml ./
RUN mvn -B dependency:go-offline
COPY src ./src
RUN mvn -B -Dmaven.test.skip=true package appassembler:assemble

FROM eclipse-temurin:8-jre-jammy

WORKDIR /app
COPY --from=build /build/target/sekiro-open-demo/ ./
RUN chmod +x /app/bin/sekiro.sh && mkdir -p /app/logs

ENV JAVA_OPTS="-Xms512m -Xmx1024m -XX:-OmitStackTraceInFastThrow -Duser.timezone=GMT+08"
EXPOSE 5612
VOLUME ["/app/logs"]

ENTRYPOINT ["/app/bin/sekiro.sh"]
