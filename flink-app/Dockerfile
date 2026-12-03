FROM flink:1.20.5-scala_2.12-java11

COPY target/flink-lib/aws-sdk/*.jar /opt/flink/lib/
COPY target/flink-lib/iceberg-flink-runtime-1.20-1.7.1.jar /opt/flink/lib/
COPY target/flink-lib/hadoop-common-3.3.6.jar /opt/flink/lib/
COPY target/flink-lib/woodstox-core-5.4.0.jar /opt/flink/lib/
COPY target/flink-lib/stax2-api-4.2.1.jar /opt/flink/lib/
COPY target/flink-lib/hadoop/hadoop-common-3.3.6.jar /opt/flink/lib/
COPY target/flink-lib/hadoop/hadoop-shaded-guava-1.1.1.jar /opt/flink/lib/