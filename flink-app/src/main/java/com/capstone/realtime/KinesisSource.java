
package com.capstone.realtime;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;

public class KinesisSource {
/* static: significa que un atributo o método pertenece a la clase y no a una instancia (objeto) particular de esa clase */
    public static KinesisStreamsSource<StockPriceEvent> create() {

        // Read configuration from environment variables
        String streamArn = System.getenv("KINESIS_STREAM_ARN");
        String region = System.getenv("AWS_REGION");
        String endpoint = System.getenv("KINESIS_ENDPOINT");
        String accessKey = System.getenv("AWS_ACCESS_KEY_ID");
        String secretKey = System.getenv("AWS_SECRET_ACCESS_KEY");

        // Validate required configuration
        if (streamArn == null || streamArn.isBlank()) {
            throw new IllegalStateException(
                "KINESIS_STREAM_ARN environment variable is required"
            );
        }

        // Configure AWS connection
        Configuration sourceConfig = new Configuration();

        sourceConfig.setString("aws.region", region);
        sourceConfig.setString("aws.endpoint", endpoint);
        sourceConfig.setString(
            "aws.credentials.provider",
            "BASIC"
        );
        sourceConfig.setString(
            "aws.credentials.provider.basic.accesskeyid",
            accessKey
        );
        sourceConfig.setString(
            "aws.credentials.provider.basic.secretkey",
            secretKey
        );

        // Read records from the beginning of the stream
        sourceConfig.set(
            KinesisSourceConfigOptions.STREAM_INITIAL_POSITION,
            KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON
        );

        // Build Kinesis source
        // Los signos < > se utilizan en Java para indicar genéricos (Generics). En este caso, sirven para especificar qué tipo de objeto vamos a utilizar
        // Estamos indicando que queremos construir un KinesisStreamsSource cuyo tipo de dato será StockPriceEvent
        return KinesisStreamsSource
            .<StockPriceEvent>builder()
            .setStreamArn(streamArn)
            .setSourceConfig(sourceConfig)
            .setDeserializationSchema(
                new StockPriceEventDeserializer()
            )
            .build();
    }
}
