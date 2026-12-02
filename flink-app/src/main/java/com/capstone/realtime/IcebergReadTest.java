
package com.capstone.realtime;

import org.apache.iceberg.Table;
import org.apache.iceberg.aws.dynamodb.DynamoDbCatalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;

import java.util.HashMap;
import java.util.Map;

public class IcebergReadTest {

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
            // 1. Inicializar el catálogo
            catalog.initialize("stock-catalog", properties);

            // 2. Identificar y cargar la tabla existente
            TableIdentifier identifier = TableIdentifier.of(
                Namespace.of("market_data"),
                "stock_aggregates"
            );

            Table table = catalog.loadTable(identifier);

            // 3. Leer los registros de Iceberg
            try (CloseableIterable<Record> records =
                    IcebergGenerics.read(table).build()) {

                int total = 0;

                for (Record record : records) {

                    System.out.println("Symbol: " +
                        record.getField("symbol"));

                    System.out.println("Open: " +
                        record.getField("open"));

                    System.out.println("High: " +
                        record.getField("high"));

                    System.out.println("Low: " +
                        record.getField("low"));

                    System.out.println("Close: " +
                        record.getField("close"));

                    System.out.println("Count: " +
                        record.getField("count"));

                    System.out.println("--------------------");

                    total++;
                }

                System.out.println("Total de registros leídos: " + total);
            }

        } finally {
            catalog.close();
        }
    }
}
