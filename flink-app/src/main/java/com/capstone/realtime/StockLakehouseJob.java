// Esta clase va a coordinar el pipeline. No se va a ocupar de configurar las credenciales ni de interpretar el JSON: 
// esas responsabilidades ya están delegadas en KinesisSource y StockPriceEventDeserializer
// punto de entrada y orquestador de la aplicación Flink


package com.capstone.realtime;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;

public class StockLakehouseJob {

    public static void main(String[] args) throws Exception {

        // 1. Create the Flink execution environment
        StreamExecutionEnvironment env =
        // asi se llama un metodo de una clase UNA CLASE PUEDE CREAR VARIOS METODOS QUE PUEDEN SER LLAMADOS INDEPENDIENTEMENTE
        // por eso en el metodo cuando haces public es como dejar un enchufe por el cual se puede hacer una conexion
                StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Create the Kinesis source
        KinesisStreamsSource<StockPriceEvent> source =
                KinesisSource.create();

        // 3. Read events from Kinesis
// 3. Read events from Kinesis
        DataStream<StockPriceEvent> events =
                env.fromSource(
                        source,
                        WatermarkStrategy
                                .<StockPriceEvent>forBoundedOutOfOrderness(
                                        Duration.ofSeconds(10)
                                )
                                .withTimestampAssigner(
                                        (event, timestamp) -> event.getTimestamp().toEpochMilli()
                                ),
                        "Kinesis Source"
                ).returns(TypeInformation.of(StockPriceEvent.class));
        
        DataStream<StockAggregate> aggregates =
                events
                        .keyBy(event -> event.getSymbol())
                        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                        .process(new StockWindowFunction());

        // 4. Print aggregated results to the console
        aggregates.print();

        // 5. Execute the Flink job
        env.execute("Stock Lakehouse Job");
    }
}