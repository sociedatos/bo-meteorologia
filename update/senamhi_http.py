"""HTTPS transport for SENAMHI observations. Keep the working route across batches."""
import random
import time
from email.utils import parsedate_to_datetime
from ipaddress import IPv4Address
from urllib.parse import urlsplit

import requests

PROXY_LIST = 'https://raw.githubusercontent.com/FusionProxies/free-proxy-list/refs/heads/main/proxies/http.txt'
QUERY_TIMEOUT = 30
ATTEMPTS_PER_ROUTE = 2
MAX_PROXIES = 30
NETWORK_ERRORS = (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError)


def rate_limit_delay(headers):
    retry = headers.get('Retry-After', '')
    reset = headers.get('X-RateLimit-Reset', '')
    if retry.isdigit():
        return int(retry) + 1
    if retry:
        try:
            reset = str(int(parsedate_to_datetime(retry).timestamp()))
        except (ValueError, TypeError, OverflowError):
            pass
    if reset.isdigit():
        return max(0, int(reset) - int(time.time()) + 1)
    return 61


def proxy_candidates():
    # Fetch directly, never with a SENAMHI payload, cookies, or a candidate proxy.
    response = requests.get(PROXY_LIST, timeout=QUERY_TIMEOUT, allow_redirects=False)
    response.raise_for_status()
    candidates = set()
    for entry in response.text.splitlines():
        host, _, port = entry.strip().partition(':')
        if port not in {'80', '8080', '3128', '3125', '8081', '8082', '8888', '999'}:
            continue
        try:
            address = IPv4Address(host)
        except ValueError:
            continue
        # Exclude the Azure platform address as well as private/reserved ranges.
        if address.is_global and not address.is_multicast and host != '168.63.129.16':
            candidates.add(f'http://{address}:{port}')
    if not candidates:
        raise RuntimeError('FusionProxies returned no usable public HTTP proxies')
    candidates = list(candidates)
    random.shuffle(candidates)
    return candidates


class SenamhiHTTP:
    def __init__(self, session=requests):
        self.session = session
        self.proxy = None
        self.candidates = []
        self.used = set()

    def _next_proxy(self):
        # Select a different endpoint for every failed pair. Never replay a
        # successful request just to test a proxy or to restart an export.
        if not self.candidates:
            for attempt in range(2):
                try:
                    self.candidates = [p for p in proxy_candidates() if p not in self.used]
                    break
                except (requests.RequestException, RuntimeError):
                    if attempt:
                        raise RuntimeError('Could not load the FusionProxies list') from None
                    time.sleep(2)
        if not self.candidates:
            raise RuntimeError('No unused FusionProxies endpoints left')
        self.proxy = self.candidates.pop()
        self.used.add(self.proxy)

    def post(self, url, **kwargs):
        return self._send(self.session.post, url, **kwargs)

    def get(self, url, **kwargs):
        return self._send(self.session.get, url, **kwargs)

    def _send(self, method, url, *, timeout, return_on_408=False, **kwargs):
        if urlsplit(url)[:2] != ('https', 'senab.senamhi.gob.bo'):
            raise ValueError('Unexpected SENAMHI destination')
        kwargs.update(allow_redirects=False, verify=True)
        for rotation in range(MAX_PROXIES + 1):
            if rotation:
                self._next_proxy()
            route = f'proxy #{len(self.used)}' if self.proxy else 'direct'
            if self.proxy:
                kwargs['proxies'] = {'https': self.proxy}
            timeouts = 0
            for attempt in range(ATTEMPTS_PER_ROUTE):
                try:
                    response = method(url, timeout=timeout, **kwargs)
                except NETWORK_ERRORS as exc:
                    failure = type(exc).__name__
                else:
                    # Rate limits and access denials stay with the caller.
                    if response.status_code not in (408, 502, 503, 504):
                        return response
                    if response.headers.get('Retry-After'):
                        return response
                    if response.status_code == 408 and return_on_408:
                        timeouts += 1
                        if timeouts == ATTEMPTS_PER_ROUTE:
                            return response
                    failure = f'HTTP {response.status_code}'
                    response.close()
                print(f'SENAMHI {route} {failure} (attempt {attempt + 1}/{ATTEMPTS_PER_ROUTE}, '
                      f'route {rotation + 1}/{MAX_PROXIES + 1})', flush=True)
                if attempt + 1 < ATTEMPTS_PER_ROUTE:
                    time.sleep(2)
        raise RuntimeError(f'SENAMHI request failed after {MAX_PROXIES + 1} routes ({failure})')
