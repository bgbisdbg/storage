# main.py (в корне проекта)
from datetime import datetime

def define_env(env):
    @env.macro
    def last_run_time():
        # Здесь мог быть запрос к БД или API
        return f"Последний запуск: {datetime.now().strftime('%Y-%m-%d %H:%M')}"
