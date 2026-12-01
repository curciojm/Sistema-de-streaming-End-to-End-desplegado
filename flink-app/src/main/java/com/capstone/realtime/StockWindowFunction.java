
package com.capstone.realtime;

import java.time.Instant;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

// ProcessWindowFunction:
// recibe StockPriceEvent, produce StockAggregate,
// utiliza String como tipo de key y TimeWindow como tipo de ventana.
// Atributos de instancia se declaran al inicio de la clase van con private o public. Pero las variables locales dentro del metodo
public class StockWindowFunction
        extends ProcessWindowFunction<
                StockPriceEvent,
                StockAggregate,
                String,
                TimeWindow> {

    @Override
    public void process(
            String symbol,
            Context context,
            Iterable<StockPriceEvent> events,
            Collector<StockAggregate> out
    ) throws Exception {

        // Variables locales para calcular OHLC + Count
        double open = 0.0;
        double high = Double.NEGATIVE_INFINITY;
        double low = Double.POSITIVE_INFINITY;
        double close = 0.0;

        long count = 0;

        Instant firstTimestamp = null;
        Instant lastTimestamp = null;

        // Obtener los límites de la ventana (una sola vez)
        Instant windowStart = Instant.ofEpochMilli(
                context.window().getStart()
        );

        Instant windowEnd = Instant.ofEpochMilli(
                context.window().getEnd()
        );

        // Recorrer los eventos recibidos en la ventana
        for (StockPriceEvent event : events) {

            double price = event.getPrice();
            Instant timestamp = event.getTimestamp();

            // Actualizar máximo y mínimo
            high = Math.max(high, price);
            low = Math.min(low, price);

            // Determinar el precio de apertura
            if (firstTimestamp == null ||
                    timestamp.isBefore(firstTimestamp)) {

                firstTimestamp = timestamp;
                open = price;
            }

            // Determinar el precio de cierre
            if (lastTimestamp == null ||
                    timestamp.isAfter(lastTimestamp)) {

                lastTimestamp = timestamp;
                close = price;
            }

            // Incrementar la cantidad de eventos
            count++;
        }

        // Evitar emitir ventanas vacías
        if (count == 0) {
            return;
        }

        // Crear el objeto con los resultados
        StockAggregate aggregate = new StockAggregate(
                symbol,
                windowStart,
                windowEnd,
                open,
                high,
                low,
                close,
                count
        );

        // Emitir la agregación al siguiente operador
        out.collect(aggregate);
    }
}