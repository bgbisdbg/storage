import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class MyRequest:
    def __init__(self, timeout=30, retries=3, backoff_factor=0.5):
        self.session = requests.Session()
        self.timeout = timeout

        retry = Retry(
            total=retries,
            connect=retries,
            read=retries,
            status=retries,
            backoff_factor=backoff_factor,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=frozenset(["GET"]),
            raise_on_status=False,
        )

        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

    def get_json(self, url, params=None):
        response = self.session.get(url, params=params, timeout=self.timeout)
        response.raise_for_status()
        return response.json()