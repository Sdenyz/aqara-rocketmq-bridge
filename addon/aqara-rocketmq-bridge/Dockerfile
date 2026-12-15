ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base-debian:bookworm
FROM --platform=$BUILDPLATFORM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /workspace
COPY service/pom.xml service/pom.xml
COPY service/src service/src
RUN mvn -f service/pom.xml -B package -DskipTests

FROM eclipse-temurin:17-jre-jammy AS jre
FROM ${BUILD_FROM}
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"

WORKDIR /app
COPY --from=build --chmod=0444 /workspace/service/target/aqara-rocketmq-bridge-0.1.0-SNAPSHOT.jar /app/bridge.jar
COPY --chmod=0555 addon/aqara-rocketmq-bridge/run.sh /run.sh
RUN groupadd -g 10001 bridge && useradd -u 10001 -g bridge -M -s /usr/sbin/nologin bridge \
    && command -v setpriv && command -v jq && java -version

CMD ["/run.sh"]
