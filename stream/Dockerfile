FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package

FROM flink:2.1.3-java17
USER root
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
COPY --from=build --chown=flink:flink /src/target/gamepulse-flink.jar /opt/flink/usrlib/gamepulse-flink.jar
USER flink
