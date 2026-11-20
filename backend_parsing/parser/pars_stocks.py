from backend_parsing.parser.norm_request import MyRequest
from backend_parsing.parser.parser_confg import SqlSripts

# Список бумаг площадки (торгуемые в данный момент). iss.only оставляет только блок securities.
BOARD_URL = (
    "https://iss.moex.com/iss/engines/stock/markets/shares/boards/{board}/securities.json"
    "?iss.meta=off&iss.only=securities&securities.columns=SECID,SECNAME,SHORTNAME"
)
DEFAULT_BOARDS = ('TQBR',)

# Синтетические эмитенты: на бирже их нет, в отчёт о «пропавших» тикерах не попадают
SYNTHETIC_TICKERS = {'MINFIN', 'RZD'}


class ParsStockTickers():
    """Загружает в rdv.tickers все акции площадок MOEX (по умолчанию TQBR).

    Существующие тикеры не трогаются (ON CONFLICT DO NOTHING): их long_name используется для
    связи эмитент <-> облигация. Тикеры из rdv.tickers, которых нет на бирже, только печатаются.
    """

    def __init__(self):
        self.client = MyRequest()
        self.sql = SqlSripts()

    def fetch_board(self, board):
        data = self.client.get_json(BOARD_URL.format(board=board))
        block = data.get('securities')
        if block is None:
            raise RuntimeError(f"В ответе MOEX нет блока securities для площадки {board}: {list(data.keys())}")
        columns = block['columns']
        return [dict(zip(columns, row)) for row in block['data']]

    def run(self, boards=DEFAULT_BOARDS, dry_run=False):
        found = {}
        for board in boards:
            rows = self.fetch_board(board)
            print(f"{board}: получено {len(rows)} бумаг")
            for row in rows:
                secid = (row.get('SECID') or '').strip().upper()
                name = (row.get('SECNAME') or row.get('SHORTNAME') or secid).strip()
                if not secid or len(secid) > 20:
                    continue
                found.setdefault(secid, name[:255])

        if not found:
            raise RuntimeError("MOEX не вернул ни одной бумаги, справочник не меняю")

        existing = set(self.sql.sql_select_target_colum('tickers_name', 'tickers') or [])
        new_rows = sorted((secid, name) for secid, name in found.items() if secid not in existing)
        missing = sorted(existing - set(found) - SYNTHETIC_TICKERS)

        print(f"В rdv.tickers уже есть: {len(existing)}, на бирже: {len(found)}, новых: {len(new_rows)}")
        if missing:
            print(f"⚠️ Есть в rdv.tickers, но нет на площадках {list(boards)} (старые или неверные тикеры): {missing}")
        if dry_run:
            print(f"dry_run: новые тикеры не записываются, например: {new_rows[:20]}")
            return 0
        if not new_rows:
            return 0

        query = ("INSERT INTO rdv.tickers (tickers_name, long_name) VALUES (%s, %s) "
                 "ON CONFLICT (tickers_name) DO NOTHING")
        inserted = self.sql.to_perform(query, rows=new_rows)
        print(f"Добавлено тикеров: {inserted}")
        return inserted
