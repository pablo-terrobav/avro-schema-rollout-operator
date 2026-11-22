# syntax=docker/dockerfile:1
# La imagen de la plataforma: un jar con los seis procesos, que se elige por el modo (run, assess-live…). Se compila
# dentro de Docker para que en el host no haga falta Java ni Maven. Es la misma que desplegará el operador.
ARG MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-21
ARG JRE_IMAGE=eclipse-temurin:21-jre

FROM ${MAVEN_IMAGE} AS build
WORKDIR /src
# Primero los pom: si solo cambia el código, las dependencias salen de la caché
COPY pom.xml ./
COPY contract/pom.xml contract/
COPY core/pom.xml core/
COPY runtime/pom.xml runtime/
COPY operator/pom.xml operator/
COPY cli/pom.xml cli/
COPY contract/avro contract/avro
COPY core/src core/src
COPY runtime/src runtime/src
COPY operator/src operator/src
COPY cli/src cli/src
# Los tests se pasan con `make it` (unitarios e integración); aquí solo se empaqueta
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package

FROM ${JRE_IMAGE}
WORKDIR /app
COPY --from=build /src/cli/target/avro-schema-rollout.jar /app/avro-schema-rollout.jar
# Los contratos, para el modo setup (topics de plataforma y registro en el SR)
COPY contract/avro /app/contract
# JVM pequeña: son seis procesos y unos pocos eventos por segundo. "avro-rollout" es lo mismo para usarlo con
# `docker compose exec <proceso> avro-rollout …` (órdenes y comprobaciones) sin crear otro contenedor
RUN printf '#!/bin/sh\nexec java -Xmx128m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -jar /app/avro-schema-rollout.jar "$@"\n' \
      > /usr/local/bin/avro-rollout && chmod +x /usr/local/bin/avro-rollout
ENTRYPOINT ["java", "-Xmx160m", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1", "-jar", "/app/avro-schema-rollout.jar"]
