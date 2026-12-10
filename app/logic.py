"""Logika murni ETL (tanpa Celery/DB) agar mudah diuji dan dijelaskan di laporan."""
import csv
import hashlib
import html
import io
import math
import re
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
INDONESIA_BBOX = {"minlatitude": -11, "maxlatitude": 6, "minlongitude": 95, "maxlongitude": 141}
HEADERS = {"User-Agent": "etl-gempa-uas/0.1 (student project)"}


# =========================== EXTRACT ===========================
def _get(url, params=None, timeout=60):
    import requests  # import lazy agar logika lain bisa diuji offline

    r = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    return r


def fetch_usgs(start, end, min_mag=4.0):
    """CSV USGS untuk wilayah Indonesia. start/end: 'YYYY-MM-DD'."""
    params = {"format": "csv", "starttime": start, "endtime": end,
              "minmagnitude": min_mag, "orderby": "time-asc", **INDONESIA_BBOX}
    text = _get(USGS_URL, params).text
    return list(csv.DictReader(io.StringIO(text)))


def fetch_bmkg_json(url):
    data = _get(url).json()["Infogempa"]["gempa"]
    return data if isinstance(data, list) else [data]


def fetch_bmkg_xml(url):
    root = ET.fromstring(_get(url).content)
    return [{c.tag: (c.text or "").strip() for c in g} for g in root.iter("gempa")]


def fetch_rss(url):
    root = ET.fromstring(_get(url).content)
    return [{"feed": url, "title": _tag(i, "title"), "link": _tag(i, "link"),
             "description": _tag(i, "description"), "pubDate": _tag(i, "pubDate")}
            for i in root.iter("item")]


def batched(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]