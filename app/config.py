import os

BROKER_URL = os.getenv("BROKER_URL", "amqp://guest:guest@localhost:5672//")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://etl:etl@localhost:5433/etl")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "200"))
USGS_MIN_MAG = float(os.getenv("USGS_MIN_MAG", "4.0"))
USGS_LOOKBACK_DAYS = int(os.getenv("USGS_LOOKBACK_DAYS", "2"))

MATCH_MAX_SECONDS = float(os.getenv("MATCH_MAX_SECONDS", "60"))
MATCH_MAX_KM = float(os.getenv("MATCH_MAX_KM", "50"))
MATCH_LOCK_ID = 424242  # kunci advisory lock Postgres
SOURCE_PRIORITY = {"bmkg": 2, "usgs": 1}  # sumber prioritas untuk wilayah Indonesia

BEAT_USGS_SEC = float(os.getenv("BEAT_USGS_SEC", "600"))
BEAT_BMKG_SEC = float(os.getenv("BEAT_BMKG_SEC", "60"))
BEAT_NEWS_SEC = float(os.getenv("BEAT_NEWS_SEC", "600"))

BMKG_JSON_URL = os.getenv("BMKG_JSON_URL", "https://data.bmkg.go.id/DataMKG/TEWS/gempaterkini.json")
BMKG_XML_URL = os.getenv("BMKG_XML_URL", "https://data.bmkg.go.id/DataMKG/TEWS/autogempa.xml")
NEWS_RSS_URLS = [
    u.strip()
    for u in os.getenv(
        "NEWS_RSS_URLS",
        "https://www.antaranews.com/rss/terkini.xml,https://www.cnnindonesia.com/nasional/rss",
    ).split(",")
    if u.strip()
]
