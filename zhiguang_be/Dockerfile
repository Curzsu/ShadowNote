FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /build
COPY docker/maven-settings.xml /tmp/maven-settings.xml
COPY pom.xml ./
COPY src ./src
RUN --mount=type=cache,target=/root/.m2/repository \
    mvn -B -ntp -s /tmp/maven-settings.xml -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre-noble
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 zhiguang \
    && useradd --system --uid 10001 --gid 10001 zhiguang \
    && install -d -m 0700 -o 10001 -g 10001 /var/lib/zhiguang/keys
WORKDIR /app
COPY --from=build /build/target/zhiguang-1.0-SNAPSHOT.jar app.jar
COPY --chmod=0755 docker/entrypoint.sh /usr/local/bin/zhiguang-entrypoint
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["zhiguang-entrypoint"]
