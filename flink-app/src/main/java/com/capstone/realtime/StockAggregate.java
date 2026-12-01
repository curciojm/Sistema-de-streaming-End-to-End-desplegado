
package com.capstone.realtime;

import java.io.Serializable;
import java.time.Instant;

public class StockAggregate implements Serializable {

    private String symbol;

    private Instant windowStart;
    private Instant windowEnd;

    private double open;
    private double high;
    private double low;
    private double close;

    private long count;

    public StockAggregate() {
    }

    public StockAggregate(
            String symbol,
            Instant windowStart,
            Instant windowEnd,
            double open,
            double high,
            double low,
            double close,
            long count) {

        this.symbol = symbol;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.open = open;
        this.high = high;
        this.low = low;
        this.close = close;
        this.count = count;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public Instant getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(Instant windowStart) {
        this.windowStart = windowStart;
    }

    public Instant getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(Instant windowEnd) {
        this.windowEnd = windowEnd;
    }

    public double getOpen() {
        return open;
    }

    public void setOpen(double open) {
        this.open = open;
    }

    public double getHigh() {
        return high;
    }

    public void setHigh(double high) {
        this.high = high;
    }

    public double getLow() {
        return low;
    }

    public void setLow(double low) {
        this.low = low;
    }

    public double getClose() {
        return close;
    }

    public void setClose(double close) {
        this.close = close;
    }

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    @Override
    public String toString() {
        return "StockAggregate{" +
                "symbol='" + symbol + '\'' +
                ", windowStart=" + windowStart +
                ", windowEnd=" + windowEnd +
                ", open=" + open +
                ", high=" + high +
                ", low=" + low +
                ", close=" + close +
                ", count=" + count +
                '}';
    }
}