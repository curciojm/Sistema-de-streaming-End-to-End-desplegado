
package com.capstone.realtime;

import org.apache.iceberg.aws.dynamodb.DynamoDbCatalog;

import java.util.HashMap;
import java.util.Map;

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

        System.out.println("Iceberg catalog initialized successfully!");

        System.out.println("Namespaces: " + catalog.listNamespaces()); // solicita al catálogo los namespaces registrados

        catalog.close();
    }
}
