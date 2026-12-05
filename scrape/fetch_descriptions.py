"""
Fetch full job descriptions from web3.career detail pages.

Each detail page embeds a schema.org JobPosting block as JSON-LD, which carries
the description text plus structured salary, location and employment fields.
That is a plain HTTP fetch, so no browser is needed here.

Only jobs missing from the job_descriptions table are fetched, so a run costs
one request per newly seen job.
"""
import argparse
import asyncio
import html
import json
import logging
import os
import random
import re
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

import httpx
import pandas as pd
from dotenv import load_dotenv
from supabase import create_client, Client

load_dotenv()

url = os.getenv('SUPABASE_URL')
key = os.getenv('SUPABASE_KEY')
supabase: Client = create_client(url, key)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

JSONLD_RE = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.S)
USER_AGENT = 'Mozilla/5.0 (compatible; jobs-pipeline/1.0)'

# Terminal outcomes get a row so the URL is not retried forever. Transient
# failures (timeouts, connection errors) are left out so the next run retries.
STATUS_OK = 'ok'
STATUS_NO_JSONLD = 'no_jsonld'
STATUS_NOT_FOUND = 'http_404'


def _text(value) -> Optional[str]:
    """Normalise JSON-LD scalars, which are often empty strings rather than absent."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return str(value)


def _timestamp(value) -> Optional[str]:
    """JSON-LD dates arrive as '2025-05-22 19:00:38 +0100'; hand Postgres ISO."""
    value = _text(value)
    if not value:
        return None
    parsed = pd.to_datetime(value, errors='coerce', utc=True)
    if pd.isna(parsed):
        return None
    return parsed.isoformat()


def parse_jsonld(html: str) -> Optional[Dict]:
    """Return the JobPosting block from a detail page, if present."""
    for block in JSONLD_RE.findall(html):
        try:
            data = json.loads(block)
        except (json.JSONDecodeError, ValueError):
            continue
        if isinstance(data, dict) and data.get('@type') == 'JobPosting':
            return data
    return None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_record(job: Dict, posting: Dict) -> Dict:
    """Map a JobPosting block onto a job_descriptions row."""
    salary = posting.get('baseSalary') or {}
    salary_value = salary.get('value') if isinstance(salary, dict) else {}
    if not isinstance(salary_value, dict):
        salary_value = {}

    location = posting.get('jobLocation') or {}
    address = location.get('address') if isinstance(location, dict) else {}
    if not isinstance(address, dict):
        address = {}

    return {
        'job_id': job['job_id'],
        'job_url': job['job_url'],
        'source': job.get('source') or 'web3.career',
        'title': html.unescape(_text(posting.get('title')) or job.get('title') or '') or None,
        'description': _text(posting.get('description')),
        'employment_type': _text(posting.get('employmentType')),
        'work_hours': _text(posting.get('workHours')),
        'job_location_type': _text(posting.get('jobLocationType')),
        'location_country': _text(address.get('addressCountry')),
        'salary_currency': _text(salary.get('currency')) if isinstance(salary, dict) else None,
        'salary_min': salary_value.get('minValue'),
        'salary_max': salary_value.get('maxValue'),
        'salary_unit': _text(salary_value.get('unitText')),
        'date_posted': _timestamp(posting.get('datePosted')),
        'valid_through': _timestamp(posting.get('validThrough')),
        'industry': _text(posting.get('industry')),
        'raw_jsonld': posting,
        'fetch_status': STATUS_OK,
        'fetched_at': _now(),
    }


def paginate(build_query, page_size: int = 1000) -> List[Dict]:
    """Page through a PostgREST table.

    range() is end-exclusive in postgrest 0.10.x (what supabase 1.0.3 pins, and
    so what CI installs) but end-inclusive in 2.x, so a page is 999 rows on one
    and 1000 on the other. Advance by the rows actually returned and stop on an
    empty page rather than comparing against an assumed page size, which would
    silently truncate on whichever version disagrees.
    """
    rows, start = [], 0
    while True:
        data = build_query().range(start, start + page_size - 1).execute().data
        if not data:
            break
        rows.extend(data)
        start += len(data)
    return rows


def get_pending_jobs(days: int, limit: int) -> List[Dict]:
    """Jobs ingested within the window that have no job_descriptions row yet."""
    cutoff = (datetime.now() - timedelta(days=days)).strftime('%Y-%m-%d')

    jobs = paginate(lambda: (
        supabase.table('web3career')
        .select('job_id,job_url,title,source')
        .gte('ingestion_date', cutoff)
    ))

    done = {row['job_id'] for row in paginate(lambda: (
        supabase.table('job_descriptions').select('job_id')
    ))}

    logger.info(f"{len(jobs)} jobs since {cutoff}, {len(done)} already stored")

    pending, seen = [], set()
    for job in jobs:
        job_id = job.get('job_id')
        if job_id is None or job_id in done or job_id in seen:
            continue
        if not job.get('job_url'):
            continue
        seen.add(job_id)
        pending.append(job)

    return pending[:limit]


async def fetch_one(client: httpx.AsyncClient, job: Dict, semaphore: asyncio.Semaphore) -> Optional[Dict]:
    """Fetch and parse one detail page. Returns None for transient failures."""
    async with semaphore:
        # Jitter so concurrent workers do not arrive in lockstep
        await asyncio.sleep(random.uniform(0.1, 0.4))

        for attempt in (1, 2):
            try:
                response = await client.get(job['job_url'])
            except (httpx.TimeoutException, httpx.TransportError) as e:
                if attempt == 2:
                    logger.warning(f"Transient failure, will retry next run: {job['job_url']} ({type(e).__name__})")
                    return None
                await asyncio.sleep(2)
                continue

            if response.status_code == 404:
                logger.info(f"Job page gone (404): {job['job_url']}")
                return {'job_id': job['job_id'], 'job_url': job['job_url'],
                        'source': job.get('source') or 'web3.career',
                        'title': job.get('title'), 'fetch_status': STATUS_NOT_FOUND,
                        'fetched_at': _now()}

            if response.status_code != 200:
                if attempt == 2:
                    logger.warning(f"HTTP {response.status_code}, will retry next run: {job['job_url']}")
                    return None
                await asyncio.sleep(2)
                continue

            posting = parse_jsonld(response.text)
            if not posting:
                logger.warning(f"No JobPosting JSON-LD: {job['job_url']}")
                return {'job_id': job['job_id'], 'job_url': job['job_url'],
                        'source': job.get('source') or 'web3.career',
                        'title': job.get('title'), 'fetch_status': STATUS_NO_JSONLD,
                        'fetched_at': _now()}

            return build_record(job, posting)

    return None


async def fetch_all(jobs: List[Dict], concurrency: int) -> List[Dict]:
    semaphore = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(max_connections=concurrency)
    async with httpx.AsyncClient(
        timeout=25,
        follow_redirects=True,
        headers={'User-Agent': USER_AGENT},
        limits=limits,
    ) as client:
        results = await asyncio.gather(*(fetch_one(client, job, semaphore) for job in jobs))
    return [r for r in results if r is not None]


def upload_records(records: List[Dict], batch_size: int = 50) -> None:
    for i in range(0, len(records), batch_size):
        batch = records[i:i + batch_size]
        supabase.table('job_descriptions').upsert(batch).execute()
        logger.info(f"Uploaded {i + len(batch)}/{len(records)} records")


def main():
    parser = argparse.ArgumentParser(description='Fetch job descriptions from web3.career detail pages')
    parser.add_argument('--days', type=int, default=45, help='Look back this many days of ingested jobs')
    parser.add_argument('--limit', type=int, default=400, help='Maximum pages to fetch in one run')
    parser.add_argument('--concurrency', type=int, default=5, help='Concurrent requests')
    parser.add_argument('--dry-run', action='store_true', help='Fetch and report without writing to Supabase')
    args = parser.parse_args()

    pending = get_pending_jobs(args.days, args.limit)
    if not pending:
        logger.info("No jobs missing descriptions, nothing to do")
        return

    logger.info(f"Fetching {len(pending)} job pages at concurrency {args.concurrency}")
    records = asyncio.run(fetch_all(pending, args.concurrency))

    ok = [r for r in records if r.get('fetch_status') == STATUS_OK]
    skipped = [r for r in records if r.get('fetch_status') != STATUS_OK]
    transient = len(pending) - len(records)

    logger.info("=== Description Fetch Summary ===")
    logger.info(f"Descriptions retrieved: {len(ok)}")
    logger.info(f"Marked unavailable: {len(skipped)}")
    logger.info(f"Transient failures (retry next run): {transient}")
    if ok:
        lengths = [len(r['description']) for r in ok if r.get('description')]
        if lengths:
            logger.info(f"Description length: mean {sum(lengths) // len(lengths)}, max {max(lengths)}")

    if args.dry_run:
        logger.info("Dry run, nothing written to Supabase")
        return

    if records:
        upload_records(records)
        logger.info("Uploaded to Supabase")


if __name__ == "__main__":
    main()
