INSERT INTO stg.accrual_bridge_stock
(
    hub_stock_id,
    boardid,
    secid,
    tradedate,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    value,
    record_source,
    version_id,
    rdv_load_ts,
    bridge_load_ts,
    deleted_flg
)
SELECT
    s.hub_stock_id,
    s.boardid,
    s.secid,
    s.tradedate,
    s.open_price,
    s.high_price,
    s.low_price,
    s.close_price,
    s.volume,
    s.value,
    s.record_source,
    s.version_id,
    s.rdv_load_ts,
    s.bridge_load_ts,
    s.deleted_flg
FROM rdv.bridge_stock s
WHERE s.deleted_flg = FALSE
  AND NOT EXISTS (
      SELECT 1
      FROM stg.accrual_bridge_stock t
      WHERE t.boardid = s.boardid
        AND t.secid = s.secid
        AND t.tradedate = s.tradedate
  );



WITH base AS
(
    SELECT
        bs.hub_stock_id,
        bs.boardid,
        bs.secid,
        bs.tradedate,

        bs.open_price,
        bs.high_price,
        bs.low_price,
        bs.close_price,
        bs.volume,
        bs.value,

        bs.record_source,
        bs.version_id,
        bs.rdv_load_ts,

        LAG(bs.close_price) OVER
        (
            PARTITION BY bs.boardid, bs.secid
            ORDER BY bs.tradedate
        ) AS prev_close_price

    FROM stg.accrual_bridge_stock bs
    WHERE COALESCE(bs.deleted_flg, FALSE) = FALSE
),
base_2 AS
(
    SELECT
        hub_stock_id,
        boardid,
        secid,
        tradedate,

        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        value,

        record_source,
        version_id,
        rdv_load_ts,

        prev_close_price,

        close_price - prev_close_price
            AS price_change,

        close_price / NULLIF(prev_close_price, 0) - 1
            AS price_change_pct,

        close_price - open_price
            AS intraday_change,

        close_price / NULLIF(open_price, 0) - 1
            AS intraday_change_pct

    FROM base
),
base_3 AS
(
    SELECT
        hub_stock_id,
        boardid,
        secid,
        tradedate,

        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        value,

        record_source,
        version_id,
        rdv_load_ts,

        prev_close_price,
        price_change,
        price_change_pct,
        intraday_change,
        intraday_change_pct,

        high_price - low_price
            AS high_low_range,

        (high_price - low_price)
            / NULLIF(prev_close_price, 0)
            AS high_low_range_pct,

        (close_price - low_price)
            / NULLIF(high_price - low_price, 0)
            AS close_position_in_day,

        GREATEST(
            high_price - low_price,
            ABS(
                high_price
                - COALESCE(prev_close_price, close_price)
            ),
            ABS(
                low_price
                - COALESCE(prev_close_price, close_price)
            )
        ) AS true_range

    FROM base_2
),
base_4 AS
(
    SELECT
        *,

        AVG(true_range) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS atr_5,

        AVG(true_range) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
        ) AS atr_14,

        AVG(true_range) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS atr_20

    FROM base_3
),
base_5 AS
(
    SELECT
        *,

        atr_14 / NULLIF(close_price, 0)
            AS atr_14_pct

    FROM base_4
),
base_6 AS
(
    SELECT
        *,

        AVG(close_price) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS sma_5,

        AVG(close_price) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
        ) AS sma_10,

        AVG(close_price) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS sma_20,

        AVG(close_price) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
        ) AS sma_50

    FROM base_5
),
base_7 AS
(
    SELECT
        *,

        close_price / NULLIF(sma_20, 0) - 1
            AS close_to_sma_20_pct

    FROM base_6
),
base_8 AS
(
    SELECT
        *,

        close_price > sma_20
            AS above_sma_20_flg,

        close_price > sma_50
            AS above_sma_50_flg,

        sma_5 / NULLIF(sma_20, 0) - 1
            AS sma_5_sma_20_spread,

        sma_20 / NULLIF(sma_50, 0) - 1
            AS sma_20_sma_50_spread

    FROM base_7
),
base_9 AS
(
    SELECT
        *,

        close_price - prev_close_price
            AS delta

    FROM base_8
),
base_10 AS
(
    SELECT
        *,

        CASE
            WHEN delta > 0
                THEN delta
            ELSE 0
        END AS gain,

        CASE
            WHEN delta < 0
                THEN ABS(delta)
            ELSE 0
        END AS loss

    FROM base_9
),
base_11 AS
(
    SELECT
        *,

        COUNT(delta) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
        ) AS periods_14,

        AVG(gain) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
        ) AS avg_gain_14,

        AVG(loss) OVER
        (
            PARTITION BY boardid, secid
            ORDER BY tradedate
            ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
        ) AS avg_loss_14

    FROM base_10
),
base_12 AS
(
    SELECT
        *,

        CASE
            WHEN periods_14 < 14
                THEN NULL

            WHEN avg_loss_14 = 0
             AND avg_gain_14 > 0
                THEN 100

            WHEN avg_loss_14 = 0
             AND avg_gain_14 = 0
                THEN NULL

            ELSE
                100
                - 100 / (
                    1 + avg_gain_14
                        / NULLIF(avg_loss_14, 0)
                )
        END AS rsi_14

    FROM base_11
),
base_13 AS
(
    SELECT
        *,

        CASE
            WHEN rsi_14 IS NULL
                THEN NULL

            WHEN rsi_14 >= 70
                THEN TRUE

            ELSE FALSE
        END AS rsi_overbought_flg,

        CASE
            WHEN rsi_14 IS NULL
                THEN NULL

            WHEN rsi_14 <= 30
                THEN TRUE

            ELSE FALSE
        END AS rsi_oversold_flg,

        CASE
            WHEN rsi_14 IS NULL
                THEN NULL

            WHEN rsi_14 > 30
             AND rsi_14 < 70
                THEN TRUE

            ELSE FALSE
        END AS rsi_neutral_flg

    FROM base_12
)
INSERT INTO idl.stock_price_features
(
    hub_stock_id,
    boardid,
    secid,
    tradedate,

    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    value,

    prev_close_price,

    price_change,
    price_change_pct,
    intraday_change,
    intraday_change_pct,

    high_low_range,
    high_low_range_pct,
    close_position_in_day,
    true_range,

    atr_5,
    atr_14,
    atr_20,
    atr_14_pct,

    sma_5,
    sma_10,
    sma_20,
    sma_50,
    close_to_sma_20_pct,

    above_sma_20_flg,
    above_sma_50_flg,
    sma_5_sma_20_spread,
    sma_20_sma_50_spread,

    delta,
    gain,
    loss,
    periods_14,
    avg_gain_14,
    avg_loss_14,
    rsi_14,

    rsi_overbought_flg,
    rsi_oversold_flg,
    rsi_neutral_flg,

    record_source,
    version_id,
    rdv_load_ts,

    idl_load_ts,
    idl_run_id
)
SELECT
    f.hub_stock_id,
    f.boardid,
    f.secid,
    f.tradedate,

    f.open_price,
    f.high_price,
    f.low_price,
    f.close_price,
    f.volume,
    f.value,

    f.prev_close_price,

    f.price_change,
    f.price_change_pct,
    f.intraday_change,
    f.intraday_change_pct,

    f.high_low_range,
    f.high_low_range_pct,
    f.close_position_in_day,
    f.true_range,

    f.atr_5,
    f.atr_14,
    f.atr_20,
    f.atr_14_pct,

    f.sma_5,
    f.sma_10,
    f.sma_20,
    f.sma_50,
    f.close_to_sma_20_pct,

    f.above_sma_20_flg,
    f.above_sma_50_flg,
    f.sma_5_sma_20_spread,
    f.sma_20_sma_50_spread,

    f.delta,
    f.gain,
    f.loss,
    f.periods_14,
    f.avg_gain_14,
    f.avg_loss_14,
    f.rsi_14,

    f.rsi_overbought_flg,
    f.rsi_oversold_flg,
    f.rsi_neutral_flg,

    f.record_source,
    f.version_id,
    f.rdv_load_ts,

    CURRENT_TIMESTAMP AS idl_load_ts,

FROM base_13 f
WHERE NOT EXISTS
(
    SELECT 1
    FROM idl.stock_price_features existing
    WHERE existing.boardid = f.boardid
      AND existing.secid = f.secid
      AND existing.tradedate = f.tradedate
);


TRUNCATE TABLE stg.accrual_bridge_stock;


