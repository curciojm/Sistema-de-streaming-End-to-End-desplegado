// Esta clase va a coordinar el pipeline. No se va a ocupar de configurar las credenciales ni de interpretar el JSON: 
// esas responsabilidades ya están delegadas en KinesisSource y StockPriceEventDeserializer
// punto de entrada y orquestador de la aplicación Flink
        // // 1. Create the Flink execution environment
        // StreamExecutionEnvironment env =
        // // asi se llama un metodo de una clase UNA CLASE PUEDE CREAR VARIOS METODOS QUE PUEDEN SER LLAMADOS INDEPENDIENTEMENTE
        // // por eso en el metodo cuando haces public es como dejar un enchufe por el cual se puede hacer una conexion



package com.capstone.realtime;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.catalog.TableIdentifier;

public class StockLakehouseJob {

    public static void main(String[] args) throws Exception {

        // 1. Crear el entorno de ejecución de Flink
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Habilitar checkpoints para permitir commits de Iceberg
        // recorda persistencia contra fallos
        env.enableCheckpointing(60_000);

        // 3. Crear la fuente de Kinesis
        DataStream<StockPriceEvent> events = env
                .fromSource(
                        KinesisSource.create(), // recorda que es la ventana que se analizan. Pero del ultimo visto desde la watermark ver pag 66 apunte
                        WatermarkStrategy
                                .<StockPriceEvent>forBoundedOutOfOrderness(
                                        Duration.ofSeconds(10)) // cuánto retraso respecto del evento más avanzado toleramos para considerar que los datos anteriores ya deberían haber llegado
                                .withTimestampAssigner(
                                        (event, timestamp) ->
                                                event.getTimestamp().toEpochMilli()),
                        "Kinesis Source"
                )
                .returns(StockPriceEvent.class);

        // 4. Agrupar por símbolo y calcular agregaciones cada un minuto
        DataStream<StockAggregate> aggregates = events
                .keyBy(event -> event.getSymbol())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .process(new StockWindowFunction());

        // 5. Convertir las agregaciones a RowData
        DataStream<RowData> rows = aggregates
                .map(StockAggregateToRowData::convert)
                .returns(
                        InternalTypeInfo.of(
                                (RowType) StockAggregateType
                                        .getDataType()
                                        .getLogicalType()
                        )
                );

        // 6. Identificar la tabla Iceberg existente
        TableIdentifier tableIdentifier =
                TableIdentifier.of("market_data", "stock_aggregates");

        // 7. Crear el loader del catálogo
        TableLoader tableLoader = TableLoader.fromCatalog(
                IcebergCatalog.createLoader(),
                tableIdentifier
        );

        // 8. Configurar el sink de Iceberg
        FlinkSink.forRowData(rows)
                .tableLoader(tableLoader)
                .append();

        // 9. Ejecutar el job
        env.execute("Stock Lakehouse Job");
    }
}
