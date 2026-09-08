-- Table backing scrape/fetch_descriptions.py
-- Run once in the Supabase SQL editor. The pipeline's service_role key
-- bypasses RLS, so no policies are needed for the scraper to write.

create table if not exists public.job_descriptions (
  job_id            bigint primary key,          -- matches web3career.job_id
  job_url           text not null,
  source            text not null default 'web3.career',
  title             text,

  description       text,                        -- full posting text, ~4.6KB average

  -- Declared fields from the schema.org JobPosting block
  employment_type   text,                        -- Full-time, Contract, ...
  work_hours        text,                        -- Flexible, ...
  job_location_type text,                        -- TELECOMMUTE means remote
  location_country  text,
  salary_currency   text,
  salary_min        numeric,
  salary_max        numeric,
  salary_unit       text,                        -- YEAR, HOUR, ...
  date_posted       timestamptz,                 -- original posting date
  valid_through     timestamptz,                 -- date_posted + 90 days
  industry          text,

  raw_jsonld        jsonb,                       -- whole block, for fields not mapped above

  fetch_status      text not null default 'ok',  -- ok | no_jsonld | http_404
  fetched_at        timestamptz not null default now()
);

create index if not exists job_descriptions_date_posted_idx
  on public.job_descriptions (date_posted desc);

create index if not exists job_descriptions_valid_through_idx
  on public.job_descriptions (valid_through);

create index if not exists job_descriptions_fetch_status_idx
  on public.job_descriptions (fetch_status);
