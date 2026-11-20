-- =====================================================================
-- Проверка целостности RDV (задача update_link в wf_update_link_bbridge_dag).
-- Линк ticker<->bond загружается в load_hub_sat_tiker.sql; здесь только
-- контроль: при нарушении задача падает и bridge не пересобирается.
-- =====================================================================

DO $$
DECLARE
    v_problems TEXT := '';
    v_cnt      BIGINT;
BEGIN
    SELECT count(*) INTO v_cnt FROM (SELECT hk_ticker FROM rdv.hub_ticker GROUP BY 1 HAVING count(*) > 1) x;
    IF v_cnt > 0 THEN v_problems := v_problems || format(' дубли hub_ticker: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM (SELECT hk_bond FROM rdv.hub_bond GROUP BY 1 HAVING count(*) > 1) x;
    IF v_cnt > 0 THEN v_problems := v_problems || format(' дубли hub_bond: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM rdv.link_ticker_bond l
    WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = l.hk_ticker)
       OR NOT EXISTS (SELECT 1 FROM rdv.hub_bond   h WHERE h.hk_bond   = l.hk_bond);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' линк без хаба: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM rdv.link_ticker_bond l
    WHERE NOT EXISTS (SELECT 1 FROM rdv.sat_link_ticker_bond_eff e WHERE e.hk_ticker_bond = l.hk_ticker_bond);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' линк без эффективности: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM (SELECT DISTINCT hk_ticker FROM rdv.sat_stock_price) s
    WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' sat_stock_price без хаба: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM (SELECT DISTINCT hk_ticker FROM rdv.sat_ticker_dividend) s
    WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' sat_ticker_dividend без хаба: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM (SELECT DISTINCT hk_bond FROM rdv.sat_bond_price) s
    WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' sat_bond_price без хаба: %s;', v_cnt); END IF;

    SELECT count(*) INTO v_cnt FROM (SELECT DISTINCT hk_bond FROM rdv.sat_bond_terms) s
    WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond);
    IF v_cnt > 0 THEN v_problems := v_problems || format(' sat_bond_terms без хаба: %s;', v_cnt); END IF;

    IF v_problems <> '' THEN
        RAISE EXCEPTION 'Нарушена целостность RDV:%', v_problems;
    END IF;
    RAISE NOTICE 'Целостность RDV в порядке';
END
$$;

ANALYZE rdv.hub_ticker;
ANALYZE rdv.hub_bond;
ANALYZE rdv.link_ticker_bond;
ANALYZE rdv.sat_link_ticker_bond_eff;
ANALYZE rdv.sat_ticker_info;
ANALYZE rdv.sat_bond_info;
ANALYZE rdv.sat_bond_terms;
ANALYZE rdv.sat_stock_price;
ANALYZE rdv.sat_bond_price;
ANALYZE rdv.sat_ticker_dividend;
