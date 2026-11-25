import logging
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


logger = logging.getLogger(__name__)
MOEX_HOSTS = frozenset({'iss.moex.com', 'web.moex.com'})


def moex_get(url, session=None, **kwargs):
    """Skip certificate verification only for the explicitly allowed MOEX hosts."""
    target = urlsplit(url)
    is_moex = (target.scheme == 'https' and target.hostname in MOEX_HOSTS
               and target.port in (None, 443)
               and target.username is None and target.password is None)
    if is_moex:
        kwargs['verify'] = False
        kwargs['allow_redirects'] = False
        logger.warning('MOEX TLS certificate verification disabled for %s; response authenticity is not verified', target.hostname)
    response = (session if session is not None else requests).get(url, **kwargs)
    if is_moex and 300 <= response.status_code < 400:
        response.close()
        raise requests.HTTPError('MOEX redirect rejected: TLS bypass must not follow redirects', response=response)
    return response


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
        response = moex_get(url, session=self.session, params=params, timeout=self.timeout)
        response.raise_for_status()
        return response.json()
