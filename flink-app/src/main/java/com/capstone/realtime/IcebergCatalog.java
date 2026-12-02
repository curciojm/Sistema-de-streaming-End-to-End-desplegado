
package com.capstone.realtime;

import java.util.HashMap;
import java.util.Map;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.dynamodb.DynamoDbCatalog;

public class IcebergCatalog {

    public static DynamoDbCatalog create() {
//Map diccionario string:string, Map es la estructura clave valor de java
// HashMap: una implementación concreta de esa interfaz.
        Map<String, String> properties = new HashMap<>();
//properties agrega una propiedad de configuracion al diccionario, clave / valor
// acordate que son metadatos, archivo que contiene datos sobre la tabla
// {
//   "dynamodb": {
//     "table-name": "iceberg-catalog",
//     "endpoint": "http://localstack:4566"
//   }
// }
// Estos son parámetros que le indican a Iceberg cómo acceder al catálogo. Iceberg va a construir solo los metadatos
        // DynamoDB: catálogo de Iceberg
        properties.put("dynamodb.table-name", "iceberg-catalog");
        properties.put("dynamodb.endpoint", "http://localstack:4566");

        // AWS
        properties.put("dynamodb.region", "us-east-2");
        properties.put("dynamodb.access-key-id", "test");
        properties.put("dynamodb.secret-access-key", "test");

        // S3: almacenamiento de datos y metadatos
        properties.put("warehouse",
                "s3://stock-lakehouse-bronze/warehouse/");

        properties.put("io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO");

        properties.put("s3.endpoint", "http://localstack:4566");
        properties.put("s3.path-style-access", "true");
        properties.put("s3.region", "us-east-2");

        properties.put("client.region", "us-east-2");

        DynamoDbCatalog catalog = new DynamoDbCatalog();
// construye el catalogo, del objeto definido como catalog, y los propieties
        catalog.initialize("stock_catalog", properties);

        return catalog;
    }
}
