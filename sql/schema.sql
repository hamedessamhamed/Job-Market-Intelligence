
CREATE SCHEMA IF NOT EXISTS dw;

-- 1. Source Dimension
CREATE TABLE IF NOT EXISTS dw.dim_source (
    source_key SERIAL PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL UNIQUE
);

-- 2. Company Dimension
CREATE TABLE IF NOT EXISTS dw.dim_company (
    company_key SERIAL PRIMARY KEY,
    company_name VARCHAR(255) NOT NULL UNIQUE
);

-- 3. Location Dimension
CREATE TABLE IF NOT EXISTS dw.dim_location (
    location_key SERIAL PRIMARY KEY,
    location_name VARCHAR(255) NOT NULL UNIQUE
);

-- 4. Job Type Dimension
CREATE TABLE IF NOT EXISTS dw.dim_job_type (
    job_type_key SERIAL PRIMARY KEY,
    team VARCHAR(255) NOT NULL DEFAULT 'Unknown',
    employment_type VARCHAR(100) NOT NULL DEFAULT 'Unknown',
    workplace_type VARCHAR(100) NOT NULL DEFAULT 'Unknown',
    CONSTRAINT uq_job_type UNIQUE (
        team,
        employment_type,
        workplace_type
    )
);

-- 5. Date Dimension
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    day_number INTEGER NOT NULL,
    month_number INTEGER NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    quarter_number INTEGER NOT NULL,
    year_number INTEGER NOT NULL
);

-- 6. Fact Jobs
CREATE TABLE IF NOT EXISTS dw.fact_jobs (
    fact_job_key BIGSERIAL PRIMARY KEY,

    job_id VARCHAR(255) NOT NULL,

    source_key INTEGER NOT NULL
        REFERENCES dw.dim_source(source_key),

    company_key INTEGER NOT NULL
        REFERENCES dw.dim_company(company_key),

    location_key INTEGER NOT NULL
        REFERENCES dw.dim_location(location_key),

    job_type_key INTEGER NOT NULL
        REFERENCES dw.dim_job_type(job_type_key),

    fetched_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    first_seen_date_key INTEGER
        REFERENCES dw.dim_date(date_key),

    title VARCHAR(500) NOT NULL,
    description TEXT,
    job_url TEXT,

    fetched_at TIMESTAMP,
    first_seen_at TIMESTAMP,

    CONSTRAINT uq_fact_job UNIQUE (
        source_key,
        company_key,
        job_id
    )
);

-- Useful analytical indexes
CREATE INDEX IF NOT EXISTS idx_fact_jobs_company
ON dw.fact_jobs(company_key);

CREATE INDEX IF NOT EXISTS idx_fact_jobs_location
ON dw.fact_jobs(location_key);

CREATE INDEX IF NOT EXISTS idx_fact_jobs_fetched_date
ON dw.fact_jobs(fetched_date_key);

CREATE INDEX IF NOT EXISTS idx_fact_jobs_job_type
ON dw.fact_jobs(job_type_key);
