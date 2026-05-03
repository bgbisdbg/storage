import json

import pandas as pd
import psycopg
import requests
import io

conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "localhost",
    "port": 5434
}

engen = psycopg.connect(**conn_params)


# with engen.cursor() as cur:
#     cur.execute("SELECT * FROM rdv.prices_raw")
#     print(cur.fetchone())
#     engen.close()

# engen.close()


TOKEN = 'y0__xCFqPaSBhj3p0AgtNeNiRe2hMRCEQaDPzGjmWcGHFnZ7sFPDQ'  # Не забыть убрать
headers = {'Authorization': f'OAuth {TOKEN}'}
base_url = 'https://cloud-api.yandex.net/v1/disk'


class YandexDisk():

    def __init__(self, token, base_url='https://cloud-api.yandex.net/v1/disk'):
        self.base_url = base_url
        self.headers = {'Authorization': f'OAuth {token}'}

    def api_call(self, method, endpoint, params=None):

        url = f'{base_url}/{endpoint}'
        resp = requests.request(method, url, headers=headers, params=params, timeout=30)

        if resp.status_code == 200:
            if endpoint == '':
                data = resp.json()
                total_gb = data["total_space"] / 1024 ** 3
                used_gb = data["used_space"] / 1024 ** 3
                free_gb = total_gb - used_gb
                print(f'💾 Всего: {total_gb:.1f} ГБ, занято: {used_gb:.1f} ГБ, свободно: {free_gb:.1f} ГБ')
                return data
            else:
                data = resp.json()
                return data
        else:
            print(f'ОШИБКА: {resp.text}')
            return None

    def get_folders(self):
        src_dir = self.api_call('GET', 'resources', {'path': '/Storage'})

        tables = []
        for item in src_dir['_embedded']['items']:
            if item['mime_type'] in ('text/csv', 'text/plain'):
                tables.append({
                    'name': item['name'],
                    'path': item['path'],
                    'url': item['file'],
                    'size': item['size']
                })
        print(tables)
        return tables

    def load_tables(self):
        tables = self.get_folders()
        dfs = {}

        for item in tables:
            url = item["url"]
            name = item["name"].replace(".csv", "")

            try:
                r = requests.get(url, timeout=30)
                if r.status_code == 200:

                    ydf = pd.read_csv(io.StringIO(r.text), encoding='utf-8')
                    dfs[name] = ydf
                    print(ydf)
                    print(f"✅ Загрузка и парсинг успешны: {name}, статус {r.status_code}")

            except Exception as e:
                print(f"❌ Ошибка при загрузке/парсинге {name}: {e}")
                # можно вернуть None или продолжить перебор таблиц


# disk_info = api_call('GET', '')


a = YandexDisk(token=TOKEN)
a.load_tables()