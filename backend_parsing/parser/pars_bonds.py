import pandas as pd
from io import BytesIO

from backend_parsing.parser.norm_request import moex_get
from backend_parsing.parser.parser_confg import SqlSripts

URL = "https://web.moex.com/moex-web-icdb-api/api/v2/export/ru_securities-list?Format.Type=csv&Data.Direction=asc&Data.Language=ru&Format.Delimiter=semicolon"


class ParsTickerBonds():
    def load_moex_securities_list(self, url: str) -> pd.DataFrame:
        headers = {"User-Agent": "Mozilla/5.0"}
        resp = moex_get(url, headers=headers, timeout=60)
        resp.raise_for_status()

        return pd.read_csv(
            BytesIO(resp.content),
            sep=";",
            encoding="cp1251",
            low_memory=False,
        )

    def pick_col(self, df: pd.DataFrame, variants: list[str]) -> str:
        for col in df.columns:
            low = col.lower()
            if any(v.lower() in low for v in variants):
                return col
        raise KeyError(f"Не найдена колонка по вариантам: {variants}")

    # Типы бумаг, которые грузим в rdv.tickers_bonds
    EXCHANGE_BOND_TYPE = "Облигация биржевая"
    OFZ_TYPE = "Облигация федерального займа"
    # Префикс в long_name для ОФЗ: по нему get_joined_tickers_bonds
    # связывает их с синтетическим тикером MINFIN (rdv.tickers.long_name = 'ОФЗ')
    OFZ_NAME_PREFIX = "ОФЗ"

    @staticmethod
    def _clean(value):
        value = "" if value is None else str(value).strip()
        return None if value.lower() in ("", "nan", "none") else value

    def prepare_rows(self, df: pd.DataFrame) -> list[tuple]:
        sec_col = self.pick_col(df, ["вид ценной бумаги", "instrument_type"])
        name_col = self.pick_col(df, ["полное фирменное наименование", "emitent_full_name"])
        isin_col = self.pick_col(df, ["isin"])
        code_col = self.pick_col(df, ["торговый код", "trade_code"])

        rows = {}
        for _, row in df[[sec_col, name_col, isin_col, code_col]].iterrows():
            sec_type = self._clean(row[sec_col])
            long_name = self._clean(row[name_col])

            if sec_type == self.EXCHANGE_BOND_TYPE:
                # Биржевые облигации: на MOEX SECID совпадает с ISIN
                code = self._clean(row[isin_col])
            elif sec_type == self.OFZ_TYPE:
                # ОФЗ: в истории MOEX SECID = торговый код (SU26207RMFS9), а не ISIN,
                # иначе вставка в rdv.bonds упадёт по FK fk_bonds_ticker
                code = self._clean(row[code_col]) or self._clean(row[isin_col])
                long_name = f"{self.OFZ_NAME_PREFIX} {code} {long_name or ''}".strip()
            else:
                continue

            if not code or len(code) > 12:
                continue
            rows.setdefault(code, (code, long_name))

        return list(rows.values())

    def run(self):
        """Метод для выполнения парсинга и загрузки в БД"""
        df = self.load_moex_securities_list(URL)
        rows = self.prepare_rows(df)

        sql = """
        INSERT INTO rdv.tickers_bonds (tickers_bonds, long_name)
        VALUES (%s, %s)
        ON CONFLICT (tickers_bonds) DO UPDATE
        SET long_name = EXCLUDED.long_name
        """

        db = SqlSripts()
        inserted = db.to_perform(sql, rows=rows)

        print(f"Подготовлено строк: {len(rows)}")
        print(f"Результат вставки: {inserted}")
        return inserted

