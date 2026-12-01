/* dobule es 64 bits de float, para ser mas exactos podria ser BigDecimal pero con esto alcanza */
/* void indica que un método no devuelve ningún valor. */
/* es usado en clases que creamos donde toman modifican y guardan pero nada mas */
/* public class StockPriceEvent implements Serializable { es la clase pero  public StockPriceEvent(String symbol, double price, Instant timestamp) {
es el consturctor se hace asi. inicializa un objeto
en Java los constructores deben llamarse exactamente igual que la clase
en python usas el def __init__( y listo aca hay que llamarlo de la misma manera*/
/*los constructores se colocan después de los atributos y antes de los métodos*/
/*Atributos: son las características o propiedades que describen a un objeto. Representan los datos que el objeto almacena, es decir, su estado.
Métodos: son las operaciones o acciones que un objeto puede realizar. Definen su comportamiento y permiten consultar o modificar sus atributos.*/

/* en python si la funcion no devuelve nada no pones return y listo en java En Java, en cambio, 
tenés que declarar qué devuelve cada método. Si no devuelve nada, escribís void*/

// El objeto propiamente dicho será una instancia de StockAggregate, creada mediante uno de sus constructores.

// LA ESTRUCTURA SUELE SER
// public class StockPriceEvent {

//     // 1. Atributos
//     private String symbol;
//     private double price;

//     // 2. Constructor
//     public StockPriceEvent(String symbol, double price) {
//         this.symbol = symbol;
//         this.price = price;
//     }

//     // 3. Métodos
//     public String getSymbol() {
//         return symbol;
//     }

//     public double getPrice() {
//         return price;
//     }

//     public void updatePrice(double newPrice) {
//         this.price = newPrice;
//     }
// }

package com.capstone.realtime;

import java.io.Serializable;
import java.time.Instant;

public class StockPriceEvent implements Serializable {
/* declaracion de los ATRIBUTOS */
    private String symbol;
    private double price; /* se declara que el precio va a ser float 64 bits */
    private Instant timestamp;
/* nombre de la clase */
    public StockPriceEvent() {
    }
/* alamacenamiento de los valores, CONSTRUCTOR */
// this es como hacer self
    public StockPriceEvent(String symbol, double price, Instant timestamp) {
        this.symbol = symbol;
        this.price = price; /* se almacena el precio */
        this.timestamp = timestamp;
    }
/* METODOS */
    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public double getPrice() {
        return price; /* se toma el precio */
    }

    public void setPrice(double price) { /* se cambia su estado a float y se avisa que no se devuelve nada con void, necesario en java*/
        this.price = price;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }
/* OBJETO */
    @Override /* asi queda el event, se escriben las cosas */
    public String toString() {
        return "StockPriceEvent{" +
                "symbol='" + symbol + '\'' +
                ", price=" + price +
                ", timestamp=" + timestamp +
                '}';
    }
}

// Esto sera completado con por ej:
// StockPriceEvent event = new StockPriceEvent(
//     "AAPL",
//     150.50,
//     Instant.now()
// );