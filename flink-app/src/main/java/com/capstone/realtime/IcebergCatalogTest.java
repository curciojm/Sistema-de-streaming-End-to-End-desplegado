
package com.capstone.realtime;

import org.apache.iceberg.aws.dynamodb.DynamoDbCatalog;

import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

public class IcebergCatalogTest {

    public static void main(String[] args) throws Exception {

        Map<String, String> properties = new HashMap<>();

        properties.put("dynamodb.table-name", "iceberg-catalog");
        properties.put("dynamodb.endpoint", "http://localhost:4566");

        properties.put("client.region", "us-east-2");
        properties.put("client.access-key-id", "test");
        properties.put("client.secret-access-key", "test");

        properties.put("io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put("s3.endpoint", "http://localhost:4566");
        properties.put("s3.path-style-access", "true");

        properties.put("warehouse",
                "s3://stock-lakehouse-bronze/iceberg/warehouse/");

        DynamoDbCatalog catalog = new DynamoDbCatalog();

        try {
            catalog.initialize("stock-catalog", properties);

            // 1. Crear namespace si no existe
            Namespace namespace = Namespace.of("market_data");

            if (!catalog.namespaceExists(namespace)) {
                catalog.createNamespace(namespace);
                System.out.println("Namespace creado: " + namespace);
            }

            // 2. Identificar la tabla
            TableIdentifier tableIdentifier =
                    TableIdentifier.of(namespace, "stock_aggregates");

            // 3. Definir esquema
            Schema schema = new Schema(
                Types.NestedField.required(1, "symbol", Types.StringType.get()),
                Types.NestedField.required(2, "window_start", Types.TimestampType.withZone()),
                Types.NestedField.required(3, "window_end", Types.TimestampType.withZone()),
                Types.NestedField.required(4, "open", Types.DoubleType.get()),
                Types.NestedField.required(5, "high", Types.DoubleType.get()),
                Types.NestedField.required(6, "low", Types.DoubleType.get()),
                Types.NestedField.required(7, "close", Types.DoubleType.get()),
                Types.NestedField.required(8, "count", Types.LongType.get())
            );

            // 4. Crear tabla si no existe
            if (!catalog.tableExists(tableIdentifier)) {
                catalog.createTable(
                    tableIdentifier,
                    schema,
                    PartitionSpec.unpartitioned()
                );

                System.out.println("Tabla creada: " + tableIdentifier);
            }

            // 5. Cargar la tabla
            Table table = catalog.loadTable(tableIdentifier);

            // 6. Crear registro
            GenericRecord record = GenericRecord.create(table.schema());

            record.setField("symbol", "AAPL");
            record.setField(
                "window_start",
                OffsetDateTime.of(2026, 12, 2, 12, 0, 0, 0, ZoneOffset.UTC)
            );
            record.setField(
                "window_end",
                OffsetDateTime.of(2026, 12, 2, 12, 1, 0, 0, ZoneOffset.UTC)
            );
            record.setField("open", 275.50);
            record.setField("high", 276.20);
            record.setField("low", 275.10);
            record.setField("close", 275.90);
            record.setField("count", 30L);

            // 7. Crear archivo Parquet en S3
            String filePath = table.location()
                    + "/data/"
                    + UUID.randomUUID()
                    + ".parquet";

            OutputFile outputFile =
                    table.io().newOutputFile(filePath);

            try (FileAppender<Record> writer = Parquet.write(outputFile)
                    .schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::buildWriter)
                    .build()) {

                writer.add(record);
            }

            // 8. Registrar el archivo Parquet en Iceberg
            DataFile dataFile = DataFiles.builder(table.spec())
                    .withPath(filePath)
                    .withFormat(FileFormat.PARQUET)
                    .withRecordCount(1)
                    .withFileSizeInBytes(outputFile.toInputFile().getLength())
                    .build();

            // 9. Confirmar el append y crear un nuevo snapshot
            table.newAppend()
                    .appendFile(dataFile)
                    .commit();

            // 10. Verificar resultado
            table.refresh();

            System.out.println("Archivo Parquet: " + filePath);
            System.out.println("Registros insertados: 1");
            System.out.println("Snapshot: " + table.currentSnapshot().snapshotId());
            System.out.println("Tablas: " + catalog.listTables(namespace));

            System.out.println("Escritura Iceberg completada correctamente!");

        } finally {
            catalog.close();
        }
    }
}
