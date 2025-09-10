#!/usr/bin/env python3
"""
tracker_scanner.py  – crawl a list of domains and record
which known analytics/tracking scripts they embed.
No user data is ever stored.
"""
import asyncio, json, time, sys, hashlib, logging, csv
import os
from logging.handlers import RotatingFileHandler
from urllib.parse import urljoin, urlparse
from datetime import datetime, timezone
from sqlalchemy.dialects.sqlite import insert as sqlite_upsert

import aiohttp, aiolimiter, tldextract
from bs4 import BeautifulSoup
from playwright.async_api import async_playwright
from sqlalchemy import create_engine, Column, String, DateTime, Index
from sqlalchemy.orm import declarative_base, sessionmaker

def fmt_delta(start):
    return f"{time.time()-start:1f}s"

DB_URL = "sqlite:///tracker_census.db"
DOMAINS_CSV = "domains.csv"          # one domain per line
RATE = 15                            # max requests per second
WORKERS = 20
RETRY = 3
TIMEOUT = 12

# 1) ---------- Tracker signatures ----------
# Expand to common analytics/tracker endpoints
SIGNATURES = [
    ("Google Tag Manager",        "googletagmanager.com/gtm.js"),
    ("Google Analytics (gtag)",   "google-analytics.com/gtag/js"),
    ("Google Analytics (collect)","google-analytics.com/collect"),
    ("Google Analytics GA4",      "google-analytics.com/g/collect"),
    ("Google Analytics (ua)",     "google-analytics.com/analytics.js"),
    ("GA classic gif",            "ssl.google-analytics.com/__utm.gif"),
    ("Meta Pixel",                "connect.facebook.net/en_US/fbevents.js"),
    ("Meta Signals",              "connect.facebook.net/signals/config"),
    ("LinkedIn Insight",          "snap.licdn.com/li.lms-analytics"),
    ("Twitter / X analytics",     "static.ads-twitter.com/uwt.js"),
    ("Microsoft Clarity",         "clarity.ms/script"),
    ("Adobe Analytics",           "omtrdc.net"),
    ("Mixpanel",                  "cdn.mxpnl.com"),
    ("Amplitude",                 "cdn.amplitude.com/libs"),
    ("Hotjar",                    "static.hotjar.com"),
    ("Matomo",                    "matomo.js"),
    ("Piwik",                     "piwik.js"),
    ("StatCounter",               "statcounter.com/counter/counter.js"),
]

# 2) ---------- DB model ----------
Base = declarative_base()
class SiteTracker(Base):
    __tablename__ = "site_tracker"
    domain      = Column(String, primary_key=True)
    tracker     = Column(String, primary_key=True)
    script_url  = Column(String)
    first_seen  = Column(DateTime, default=datetime.utcnow)
    last_seen   = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (Index("idx_domain", "domain"), Index("idx_tracker", "tracker"))

engine = create_engine(DB_URL, future=True, echo=False)
Session = sessionmaker(bind=engine, expire_on_commit=False)

# 3) ---------- Helpers ----------
def normalize_domain(url):
    ext = tldextract.extract(url)
    return ext.registered_domain.lower()

def sha256(s):
    return hashlib.sha256(s.encode()).hexdigest()


async def fetch(session, url):
    for attempt in range(1, RETRY+1):
        try:
            async with limiter:
                async with session.get(url, timeout=TIMEOUT, ssl=True) as resp:
                    if resp.status == 200:
                        text = await resp.text()
                        return text
                    if resp.status == 404:
                        return None
        except Exception as e:
            logging.debug("fetch error %s: %s", url, e)
            await asyncio.sleep(2**attempt)
    return None

# 5) ---------- Static parse ----------
def check_static(html, base_url):
    found = set()
    soup = BeautifulSoup(html, "lxml")
    for tag in soup.find_all("script", src=True):
        src = urljoin(base_url, tag["src"])
        for name, sig in SIGNATURES:
            if sig in src:
                found.add((name, src))
    return found

# 6) ---------- Dynamic parse ----------
async def check_dynamic(page, base_url):
    found = set()
    buffer = []

    def _capture(req):
        url = req.url
        # Remove temporary noisy per-request logging for large crawl
        # logging.debug("   → %s", url)
        for name, sig in SIGNATURES:
            if sig in url:
                buffer.append((name, url))

    page.on("request", _capture)
    try:
        await page.goto(base_url, wait_until="networkidle", timeout=30_000)
    except Exception as e:
        logging.debug("playwright goto error %s: %s", base_url, e)
    await page.close()
    return set(buffer)

# 7) ---------- Main crawl ----------
async def crawl_domain(domain, session, browser):
    base_url = f"https://{domain}"
    html = await fetch(session, base_url)
    static = check_static(html or "", base_url) if html else set()

    page = await browser.new_page(user_agent="TrackerCensusBot/1.0 (+https://example.com/bot)")
    dynamic = await check_dynamic(page, base_url)

    merged = static.union(dynamic)
    if not merged:
        merged.add(("None detected", ""))

    # Upsert results into the database
    s = Session()
    try:
        for tracker, script_url in merged:
            stmt = sqlite_upsert(SiteTracker).values(
                domain=domain,
                tracker=tracker,
                script_url=script_url,
                last_seen=datetime.now(timezone.utc)
            )
            stmt = stmt.on_conflict_do_update(
                index_elements=["domain", "tracker"],
                set_=dict(script_url=stmt.excluded.script_url,
                          last_seen=stmt.excluded.last_seen)
            )
            s.execute(stmt)
        s.commit()
    finally:
        s.close()
    return len(merged)
 
async def main():
    Base.metadata.create_all(engine)
    domains = [d.strip() for d in open(DOMAINS_CSV).readlines() if d.strip()][:50_000]
    async with aiohttp.ClientSession() as session, async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        semaphore = asyncio.Semaphore(WORKERS)
        async def bounded_crawl(d):
            async with semaphore:
                return await crawl_domain(d, session, browser)
        results = await asyncio.gather(*[bounded_crawl(d) for d in domains])
        await browser.close()
    print("Finished. Total tracker rows:", sum(results))

if __name__ == "__main__":
    # Set up console + rotating file logging so you can view logs in the IDE
    log_dir = os.path.join(os.path.dirname(__file__), "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, "tracker_scanner.log")

    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    # Console handler (simple format)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("%(levelname)s %(message)s"))

    # Rotating file handler (timestamps, 5MB x 5 backups)
    fh = RotatingFileHandler(log_path, maxBytes=5_000_000, backupCount=5, encoding="utf-8")
    fh.setLevel(logging.INFO)
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))

    logger.handlers.clear()
    logger.addHandler(ch)
    logger.addHandler(fh)

    logging.info("Starting tracker scanner…")
    asyncio.run(main())