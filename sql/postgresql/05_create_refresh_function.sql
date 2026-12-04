BEGIN;

CREATE OR REPLACE FUNCTION analytics.refresh_stock_ohlc_1m()
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER -- permite que se ejecute con permisos de quien creo la funcion
SET search_path = pg_catalog, analytics, pg_temp
AS $$
BEGIN
    REFRESH MATERIALIZED VIEW analytics.stock_ohlc_1m;
END;
$$;

REVOKE ALL ON FUNCTION analytics.refresh_stock_ohlc_1m() FROM PUBLIC;

GRANT EXECUTE ON FUNCTION analytics.refresh_stock_ohlc_1m()
TO stock_consumer;

COMMIT;