-- =====================================================================
-- idl.stock_daily — полная пересборка из rdv.bridge_stock и rdv.bridge_dividend
--
-- Дивиденды:
--   первый день без дивиденда (ex-date) определяется по дате закрытия реестра:
--     режим T+1 (с 31.07.2023) — первый торговый день >= даты реестра;
--     режим T+2 (до 31.07.2023) — последний торговый день < даты реестра.
--   Если бумага в этот день не торговалась, дивиденд относится
--   к её следующему дню со сделками.
-- Поправка на дивиденды и сплиты (обратная, мультипликативная):
--   f = 1 - D / close_накануне;  adj_factor(t) = произведение f всех
--   дивидендов ПОСЛЕ t;  adj_* = цена * adj_factor.
--   Последняя цена не меняется, прошлые цены уменьшаются.
--   Отношения adj_close(t) / adj_close(t-k) зависят только от дивидендов
--   внутри (t-k, t], поэтому заглядывания в будущее в индикаторах нет.
-- Сплиты и консолидации определяются автоматически: если close_накануне / close
--   близко (±15%) к 5, 10, 20, 25, 50, 100, 1000, 5000 или к обратному числу,
--   это сплит с коэффициентом split_coef (10 = 1 акция -> 10 акций).
--   Прошлые цены делятся на split_coef, прошлые объёмы умножаются (adj_volume).
-- Подтверждённые корпоративные действия из dict.corporate_action
--   (verification_status = 'verified_primary') применяются в первый день со сделками
--   >= effective_date и заменяют автоопределение на ту же дату бумаги.
--   Автоопределение на остальных датах не меняется.
-- return_1d = close / (close_накануне / split_coef - D) - 1  (то же, что по adj_close).
-- =====================================================================

TRUNCATE TABLE idl.stock_daily;

INSERT INTO idl.stock_daily (
    hk_ticker, tradedate, secid, boardid,
    open, high, low, close, volume, value, traded_flg,
    dividend_value, ex_div_flg, split_coef, adj_factor,
    adj_open, adj_high, adj_low, adj_close, adj_volume,
    return_1d, log_return_1d,
    calc_version, idl_load_ts
)
WITH cal AS (           -- торговый календарь: дни, когда торговалась хоть одна акция
    SELECT DISTINCT tradedate
    FROM rdv.bridge_stock
    WHERE NOT coalesce(deleted_flg, false) AND close_price IS NOT NULL
),
traded0 AS (           -- дни со сделками по бумаге + цена закрытия накануне
    SELECT hk_ticker, tradedate, close_price,
           lag(close_price) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS raw_prev_close
    FROM rdv.bridge_stock
    WHERE NOT coalesce(deleted_flg, false) AND close_price > 0
),
split_k AS (           -- кандидаты коэффициентов сплита
    SELECT k::NUMERIC AS k FROM (VALUES (5),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
    UNION ALL
    SELECT 1 / k::NUMERIC FROM (VALUES (5),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
),
auto_splits AS (
    SELECT t.hk_ticker, t.tradedate, max(s.k) AS split_coef
    FROM traded0 t
    JOIN split_k s
      ON t.raw_prev_close / t.close_price BETWEEN s.k * 0.85 AND s.k * 1.15
    GROUP BY t.hk_ticker, t.tradedate
),
override_splits AS (   -- подтверждённые записи справочника; несколько действий в один день перемножаются
    SELECT x.hk_ticker, x.apply_date AS tradedate,
           round(exp(sum(ln(x.split_coef))), 12) AS split_coef
    FROM (
        SELECT o.hk_ticker, o.effective_date, o.split_coef, min(t.tradedate) AS apply_date
        FROM dict.corporate_action o
        JOIN traded0 t ON t.hk_ticker = o.hk_ticker AND t.tradedate >= o.effective_date
        WHERE o.verification_status = 'verified_primary'
        GROUP BY o.hk_ticker, o.effective_date, o.split_coef
    ) x
    GROUP BY x.hk_ticker, x.apply_date
),
splits AS (
    SELECT hk_ticker, tradedate, split_coef FROM override_splits
    UNION ALL
    SELECT a.hk_ticker, a.tradedate, a.split_coef
    FROM auto_splits a
    WHERE NOT EXISTS (
        SELECT 1 FROM override_splits o
        WHERE o.hk_ticker = a.hk_ticker AND o.tradedate = a.tradedate
    )
),
traded AS (
    SELECT t.hk_ticker, t.tradedate, t.close_price,
           coalesce(sp.split_coef, 1)               AS split_coef,
           t.raw_prev_close / coalesce(sp.split_coef, 1) AS prev_close   -- в масштабе текущего дня
    FROM traded0 t
    LEFT JOIN splits sp ON sp.hk_ticker = t.hk_ticker AND sp.tradedate = t.tradedate
),
div_ex AS (            -- ex-date по календарю рынка
    SELECT d.hk_ticker, d.registryclosedate, d.value,
           CASE WHEN d.registryclosedate >= DATE '2023-07-31'
                THEN min(CASE WHEN c.tradedate >= d.registryclosedate THEN c.tradedate END)
                ELSE max(CASE WHEN c.tradedate <  d.registryclosedate THEN c.tradedate END)
           END AS ex_date
    FROM rdv.bridge_dividend d
    CROSS JOIN cal c
    WHERE d.value > 0
    GROUP BY d.hk_ticker, d.registryclosedate, d.value
),
div_apply AS (         -- первый день со сделками по бумаге >= ex-date
    SELECT x.hk_ticker, x.apply_date, sum(x.value) AS dividend_value
    FROM (
        SELECT e.hk_ticker, e.registryclosedate, e.value, min(t.tradedate) AS apply_date
        FROM div_ex e
        JOIN traded t ON t.hk_ticker = e.hk_ticker AND t.tradedate >= e.ex_date
        WHERE e.ex_date IS NOT NULL
        GROUP BY e.hk_ticker, e.registryclosedate, e.value
    ) x
    GROUP BY x.hk_ticker, x.apply_date
),
base AS (
    SELECT b.hk_ticker, b.tradedate, b.secid, b.boardid,
           b.open_price, b.high_price, b.low_price, b.close_price,
           b.volume, b.value,
           (t.tradedate IS NOT NULL)            AS traded_flg,
           t.prev_close,
           CASE WHEN t.split_coef <> 1 THEN t.split_coef END AS split_coef,
           -ln(coalesce(t.split_coef, 1))      AS ln_s,
           da.dividend_value,
           CASE WHEN da.dividend_value IS NOT NULL
                 AND t.prev_close > da.dividend_value
                THEN ln(1 - da.dividend_value / t.prev_close)
                ELSE 0
           END                                  AS ln_f
    FROM rdv.bridge_stock b
    LEFT JOIN traded t
           ON t.hk_ticker = b.hk_ticker AND t.tradedate = b.tradedate
    LEFT JOIN div_apply da
           ON da.hk_ticker = b.hk_ticker AND da.apply_date = b.tradedate
),
adj AS (
    SELECT base.*,
           exp(coalesce(sum(ln_f + ln_s) OVER (PARTITION BY hk_ticker ORDER BY tradedate
                                        ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING), 0)) AS adj_factor,
           exp(coalesce(sum(ln_s) OVER (PARTITION BY hk_ticker ORDER BY tradedate
                                        ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING), 0)) AS split_factor,
           CASE WHEN traded_flg AND prev_close > coalesce(dividend_value, 0)
                THEN close_price / (prev_close - coalesce(dividend_value, 0)) - 1
           END AS ret
    FROM base
)
SELECT
    hk_ticker, tradedate, secid, boardid,
    open_price, high_price, low_price, close_price, volume, value,
    traded_flg,
    dividend_value,
    (dividend_value IS NOT NULL)                 AS ex_div_flg,
    split_coef,
    round(adj_factor, 12)                        AS adj_factor,
    round(open_price  * adj_factor, 6)           AS adj_open,
    round(high_price  * adj_factor, 6)           AS adj_high,
    round(low_price   * adj_factor, 6)           AS adj_low,
    round(close_price * adj_factor, 6)           AS adj_close,
    round(volume / split_factor)::BIGINT         AS adj_volume,
    round(ret, 10)                               AS return_1d,
    CASE WHEN ret > -1 THEN round(ln(1 + ret), 10) END AS log_return_1d,
    1                                            AS calc_version,
    now()                                        AS idl_load_ts
FROM adj;

ANALYZE idl.stock_daily;
