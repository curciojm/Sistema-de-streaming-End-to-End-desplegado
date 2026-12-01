/* esto deserializa, stockpriceevent convierte a un formato que jackson va a tomar */

package com.capstone.realtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

public class StockPriceEventDeserializer
        implements DeserializationSchema<StockPriceEvent> { /* implements significa que una clase implementa una interfaz que va a cumplir */

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        /* ObjectMapper de jackson, convertir datos entre JSON y objetos Java */
        // NEW es la palabra reservada para nuevo objeto
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        /* JavaTimeModule módulo adicional de Jackson que le enseña a la librería cómo convertir los tipos de fecha y hora de Java 
        (la API java.time) a JSON y viceversa*/
    }

    @Override
    public StockPriceEvent deserialize(byte[] message) throws IOException {
        return objectMapper.readValue(message, StockPriceEvent.class);
    } /* throws produce una excepción */

    @Override
    public boolean isEndOfStream(StockPriceEvent event) {
        return false;
    }

    @Override
    public TypeInformation<StockPriceEvent> getProducedType() {
        return TypeInformation.of(StockPriceEvent.class);
    } /* of toma la informacion de typeinfo y le dice que es un objeto stockpriceevent 
    el resultado entonces es stockpriceevent */
}
