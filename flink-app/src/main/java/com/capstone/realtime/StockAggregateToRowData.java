
package com.capstone.realtime;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

public class StockAggregateToRowData {

    public static RowData convert(StockAggregate aggregate) {

        GenericRowData row = new GenericRowData(8);

        row.setField(0, StringData.fromString(aggregate.getSymbol()));

        row.setField(1,
                TimestampData.fromInstant(aggregate.getWindowStart()));

        row.setField(2,
                TimestampData.fromInstant(aggregate.getWindowEnd()));

        row.setField(3, aggregate.getOpen());
        row.setField(4, aggregate.getHigh());
        row.setField(5, aggregate.getLow());
        row.setField(6, aggregate.getClose());
        row.setField(7, aggregate.getCount());

        return row;
    }
}
