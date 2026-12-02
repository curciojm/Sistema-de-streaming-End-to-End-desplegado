
package com.capstone.realtime;

import org.apache.iceberg.aws.dynamodb.DynamoDbCatalog;

import java.util.HashMap;
import java.util.Map;

import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Types;

public class IcebergCatalogTest {
// try y catch es el exception de python, y ademas tiene Java también tiene finally, 
// que permite ejecutar código independientemente de si ocurrió una excepción
// y throws que declara que el método puede propagar la excepción a quien lo llamó
    public static void main(String[] args) throws Exception {

        Map<String, String> properties = new HashMap<>();

        // DynamoDB Catalog
        properties.put("dynamodb.table-name", "iceberg-catalog");
        properties.put("dynamodb.endpoint", "http://localhost:4566");

        // Credenciales y región compartidas
        properties.put("client.region", "us-east-2");
        properties.put("client.access-key-id", "test");
        properties.put("client.secret-access-key", "test");

        // S3 FileIO
        properties.put("io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put("s3.endpoint", "http://localhost:4566");
        properties.put("s3.path-style-access", "true");

        // Ubicación de las tablas
        properties.put("warehouse",
                "s3://stock-lakehouse-bronze/iceberg/warehouse/");

        DynamoDbCatalog catalog = new DynamoDbCatalog();

        catalog.initialize("stock-catalog", properties);
        // 1. Crear un namespace si todavía no existe
        Namespace namespace = Namespace.of("market_data");

        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace);
            System.out.println("Namespace creado: " + namespace);
        }

        // 2. Definir el identificador de la tabla
        TableIdentifier tableIdentifier =
            TableIdentifier.of(namespace, "stock_aggregates");

        // 3. Definir el esquema de la tabla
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

        // 4. Crear la tabla si todavía no existe
        if (!catalog.tableExists(tableIdentifier)) {
            Table table = catalog.createTable(
                tableIdentifier,
                schema,
                PartitionSpec.unpartitioned()
            );

            System.out.println("Tabla creada: " + table.name());
            System.out.println("Ubicación: " + table.location());
        }

        System.out.println("Tablas: " + catalog.listTables(namespace));

        System.out.println("Iceberg catalog initialized successfully!");

        System.out.println("Namespaces: " + catalog.listNamespaces()); // solicita al catálogo los namespaces registrados

        catalog.close();
    }
}
