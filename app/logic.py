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

# =========================== TRANSFORM: gempa ===========================
def parse_iso(s):
    dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def severity(mag):
    if mag < 4:
        return "minor"
    if mag < 5:
        return "light"
    if mag < 6:
        return "moderate"
    if mag < 7:
        return "strong"
    return "major"


def normalize_usgs(row):
    return {
        "source": "usgs",
        "source_event_id": row["id"],
        "time_utc": parse_iso(row["time"]).isoformat(),
        "lat": float(row["latitude"]),
        "lon": float(row["longitude"]),
        "depth_km": max(float(row["depth"]), 0.0),
        "magnitude": float(row["mag"]),
        "place": row.get("place") or None,
    }


def normalize_bmkg(row):
    lat_s, lon_s = row["Coordinates"].split(",")
    depth = float(re.search(r"[\d.]+", row["Kedalaman"]).group())
    eid = hashlib.sha1(f"{row['DateTime']}|{row['Coordinates']}".encode()).hexdigest()[:16]
    return {
        "source": "bmkg",
        "source_event_id": eid,
        "time_utc": parse_iso(row["DateTime"]).isoformat(),
        "lat": float(lat_s),
        "lon": float(lon_s),
        "depth_km": depth,
        "magnitude": float(row["Magnitude"]),
        "place": row.get("Wilayah") or None,
    }


def validate(rec):
    if not (-90 <= rec["lat"] <= 90 and -180 <= rec["lon"] <= 180):
        raise ValueError("koordinat tidak valid")
    if not (0 <= rec["depth_km"] <= 800):
        raise ValueError("kedalaman tidak valid")
    if not (0 <= rec["magnitude"] <= 10):
        raise ValueError("magnitudo tidak valid")
    if parse_iso(rec["time_utc"]) > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise ValueError("waktu di masa depan")
    return rec


_NORMALIZERS = {"usgs": normalize_usgs, "bmkg": normalize_bmkg}


def normalize_quakes(source, rows):
    """Return (data_valid, jumlah_ditolak)."""
    fn, ok, rejected = _NORMALIZERS[source], [], 0
    for row in rows:
        try:
            rec = validate(fn(row))
            rec["severity"] = severity(rec["magnitude"])
            ok.append(rec)
        except (KeyError, ValueError, TypeError, AttributeError):
            rejected += 1
    return ok, rejected


# =========================== TRANSFORM: berita (NLP sederhana) ===========================
STOPWORDS = set(
    "yang dan di ke dari untuk pada dengan dalam ini itu adalah akan juga atau oleh telah sudah "
    "karena sebagai tidak ada para serta mereka kami kita saat setelah sebuah antara hingga bahwa "
    "dapat lebih namun masih hanya ia dia nya the of in and to is at on for by with".split()
)
QUAKE_TERMS = ("gempa", "earthquake", "tsunami", "seismik")
_LOC_RE = re.compile(
    r"\b(?:di|dekat|wilayah|Kota|Kabupaten|Provinsi|Kab\.)\s+([A-Z][\w-]+(?:\s+[A-Z][\w-]+){0,2})"
)


def clean_text(s):
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def keywords(text, n=5):
    toks = [t for t in re.findall(r"[a-zA-Z]{3,}", text.lower()) if t not in STOPWORDS]
    return [w for w, _ in Counter(toks).most_common(n)]


def locations(text):
    return sorted(set(_LOC_RE.findall(text)))


def normalize_news(item):
    """Return dict artikel, atau None bila tidak terkait gempa."""
    title = clean_text(item.get("title"))
    summary = clean_text(item.get("description"))
    text = f"{title}. {summary}"
    link = (item.get("link") or "").strip()
    if not link or not any(t in text.lower() for t in QUAKE_TERMS):
        return None
    pub = parsedate_to_datetime(item["pubDate"])
    if pub.tzinfo is None:
        pub = pub.replace(tzinfo=timezone.utc)
    return {
        "url": link,
        "title": title,
        "summary": summary[:1000],
        "published_at": pub.astimezone(timezone.utc).isoformat(),
        "source_feed": item.get("feed"),
        "keywords": keywords(text),
        "locations": locations(text),
    }


def normalize_news_items(items):
    """Return (artikel_valid, jumlah_dilewati)."""
    ok, skipped = [], 0
    for it in items:
        try:
            art = normalize_news(it)
        except (KeyError, ValueError, TypeError):
            art = None
        if art:
            ok.append(art)
        else:
            skipped += 1
    return ok, skipped


def batched(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]