"""Task extract saja: mengambil data dari sumber dan mencatat jumlahnya di log worker."""
from datetime import date, timedelta

import requests

from . import config as C
from . import logic as L
from .celery_app import app

RETRY = dict(autoretry_for=(requests.RequestException,), retry_backoff=True,
             retry_kwargs={"max_retries": 3})


@app.task(name="etl.extract_usgs", bind=True, **RETRY)
def extract_usgs(self, start=None, end=None):
    if not start or not end:
        end_d = date.today() + timedelta(days=1)
        start, end = (end_d - timedelta(days=C.USGS_LOOKBACK_DAYS + 1)).isoformat(), end_d.isoformat()
    rows = L.fetch_usgs(start, end, C.USGS_MIN_MAG)
    print(f"[extract_usgs] {start}..{end}: {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_bmkg_json", bind=True, **RETRY)
def extract_bmkg_json(self):
    rows = L.fetch_bmkg_json(C.BMKG_JSON_URL)
    print(f"[extract_bmkg_json] {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_bmkg_xml", bind=True, **RETRY)
def extract_bmkg_xml(self):
    rows = L.fetch_bmkg_xml(C.BMKG_XML_URL)
    print(f"[extract_bmkg_xml] {len(rows)} baris")
    return len(rows)


@app.task(name="etl.extract_news")
def extract_news():
    total = 0
    for url in C.NEWS_RSS_URLS:
        try:
            total += len(L.fetch_rss(url))
        except Exception as exc:  # satu feed gagal tidak menghentikan feed lain
            print(f"[extract_news] {url}: {exc}")
    print(f"[extract_news] total {total} item")
    return total