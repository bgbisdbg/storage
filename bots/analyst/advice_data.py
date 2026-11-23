# Данные и промпт для отчёта с вердиктами (логика - в common/advice.py)
SUMMARY_PROMPT = (
    "Ты помощник частного инвестора, объясняешь простым языком, без жаргона и без "
    "английских терминов. Тебе дают дату и готовые вердикты по акциям и ОФЗ, посчитанные "
    "по правилам. Напиши блок «Коротко» - 3-4 предложения: что в целом происходит с акциями "
    "и с ОФЗ и какой общий вывод для обычного человека.\n"
    "Правила: используй ТОЛЬКО цифры из данных, не выдумывай цены, новости и причины; не "
    "называй конкретные бумаги и не меняй их вердикты; не обещай доходность; если данных мало - "
    "скажи об этом. Без списков и заголовков, только связный текст."
)

STOCKS_ADVICE = """
    SELECT secid, close, return_1d, rsi_14 AS rsi, macd_hist, sma_50, sma_200,
           above_sma200_flg AS above_sma200, dist_high_52w_pct AS dist_high_52w, hv_20
    FROM bdm.v_stock_snapshot
    WHERE liquid_flg AND secid <> ALL(%(excl)s)
    ORDER BY avg_value_20d DESC NULLS LAST LIMIT 25
"""

OFZ_ADVICE = """
    SELECT secid, shortname, bond_class, clean_price_pct, yield_eff, duration_years,
           g_spread_bp, g_spread_chg_5d, g_spread_z_60, days_to_maturity
    FROM bdm.v_bond_snapshot
    WHERE is_ofz AND liquid_flg
    ORDER BY days_to_maturity LIMIT 25
"""
