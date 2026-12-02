
package com.capstone.realtime;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

public class StockAggregateType {

    public static DataType getDataType() {

        return DataTypes.ROW(
            DataTypes.FIELD("symbol", DataTypes.STRING()),
            DataTypes.FIELD("window_start", DataTypes.TIMESTAMP_LTZ(6)),
            DataTypes.FIELD("window_end", DataTypes.TIMESTAMP_LTZ(6)),
            DataTypes.FIELD("open", DataTypes.DOUBLE()),
            DataTypes.FIELD("high", DataTypes.DOUBLE()),
            DataTypes.FIELD("low", DataTypes.DOUBLE()),
            DataTypes.FIELD("close", DataTypes.DOUBLE()),
            DataTypes.FIELD("count", DataTypes.BIGINT())
        );
    }
}
