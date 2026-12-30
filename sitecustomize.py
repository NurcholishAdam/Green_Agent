import os
import socket
import time

socket.setdefaulttimeout(float(os.getenv("SOCKET_TIMEOUT", "10")))

try:
    import requests

    _orig_request = requests.Session.request
    _cache = {}
    _ttl = float(os.getenv("ELECTRICITY_MAPS_CACHE_TTL", "300"))

    def _request(self, method, url, **kwargs):
        kwargs.setdefault("timeout", float(os.getenv("REQUESTS_TIMEOUT", "10")))
        method = method.upper()
        is_em = "electricitymap" in url.lower()
        key = (method, url, str(sorted(kwargs.get("params", {}).items())))

        if is_em and method == "GET":
            hit = _cache.get(key)
            if hit and time.time() - hit[0] < _ttl:
                return hit[1]

        resp = _orig_request(self, method, url, **kwargs)

        if is_em and method == "GET" and resp.ok:
            _cache[key] = (time.time(), resp)

        return resp

    requests.Session.request = _request
except Exception:
    pass