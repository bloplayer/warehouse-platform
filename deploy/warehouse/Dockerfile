FROM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /build
COPY warehouse-jobs/pom.xml ./pom.xml
COPY warehouse-jobs/src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -DskipTests package
RUN --mount=type=cache,target=/root/.m2 set -eu; \
    for artifact in org.apache.doris:spark-doris-connector-spark-3.5:26.1.0 com.mysql:mysql-connector-j:8.4.0 org.postgresql:postgresql:42.7.10; do \
      for attempt in 1 2 3; do \
        if mvn -B -U -ntp dependency:copy "-Dartifact=$artifact" -DoutputDirectory=/drivers; then break; fi; \
        [ "$attempt" -lt 3 ] || exit 1; \
      done; \
    done

FROM spark:3.5.8-java17 AS spark
FROM apache/dolphinscheduler-standalone-server:3.2.2
USER root
RUN command -v curl \
    && groupadd --gid 10001 warehouse \
    && useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash warehouse \
    && printf '%s\n' 'Defaults env_keep += "MASTER_KEY WAREHOUSE_SOURCE_HOSTS WAREHOUSE_SPARK_DRIVER_MEMORY WAREHOUSE_SPARK_THREADS DORIS_DATABASE DORIS_STAGE_DATABASE DORIS_WRITER_USER DORIS_WRITER_PASSWORD DORIS_REPLICAS"' > /etc/sudoers.d/warehouse-runtime \
    && chmod 0440 /etc/sudoers.d/warehouse-runtime
COPY --from=build /opt/java/openjdk /opt/java/warehouse-jdk
COPY --from=spark /opt/spark /opt/spark
COPY --from=build /build/target/warehouse-jobs.jar /opt/warehouse/warehouse-jobs.jar
COPY --from=build /drivers /opt/warehouse/drivers
COPY --chmod=755 deploy/warehouse/start-dolphin.sh deploy/warehouse/run-warehouse.sh /opt/warehouse/
ENTRYPOINT ["/bin/bash", "/opt/warehouse/start-dolphin.sh"]
