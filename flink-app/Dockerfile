FROM flink:1.20.5-scala_2.12-java11

# Apache Iceberg runtime para Flink 1.20
COPY target/flink-lib/iceberg-flink-runtime-1.20-1.7.1.jar /opt/flink/lib/

# Integración de Iceberg con AWS S3
COPY target/flink-lib/iceberg-aws-bundle-1.7.1.jar /opt/flink/lib/
