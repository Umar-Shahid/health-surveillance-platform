# ============================================================
# src/database/init_db.py
# Creates all PostgreSQL schemas and tables
# ============================================================
# Run: python src/database/init_db.py
# Safe to run multiple times — IF NOT EXISTS prevents errors
# ============================================================

import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from loguru import logger

# load_dotenv() reads your .env file and loads every key=value pair
# as an environment variable accessible via os.getenv()
load_dotenv()

def get_engine():
    """
    Build a SQLAlchemy engine from .env variables.

    SQLAlchemy connection string format:
    postgresql://user:password@host:port/database_name

    create_engine() creates a connection pool — not just one connection,
    but a managed set of connections that are reused efficiently.
    """
    user     = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "")
    host     = os.getenv("POSTGRES_HOST", "localhost")
    port     = os.getenv("POSTGRES_PORT", "5432")
    db       = os.getenv("POSTGRES_DB", "health_surveillance")

    connection_string = f"postgresql://{user}:{password}@{host}:{port}/{db}"
    return create_engine(connection_string)


def initialise_database():
    """
    Creates all schemas, tables, and indexes.

    IDEMPOTENT: every statement uses IF NOT EXISTS.
    Running this twice is identical to running it once.

    INDEX STRATEGY:
    Indexes speed up queries on frequently-filtered columns.
    Without an index, PostgreSQL reads every row (full table scan).
    With an index on country_iso3, it jumps directly to matching rows.
    Rule: index columns you JOIN on, GROUP BY, or WHERE filter.
    """
    engine = get_engine()

    # All DDL (Data Definition Language = SQL that creates structure)
    # Wrapped in one string and executed as a single transaction
    ddl = """
    -- ── Schemas ─────────────────────────────────────────────────
    -- Schemas are namespaces inside a database — like subfolders
    CREATE SCHEMA IF NOT EXISTS raw;
    CREATE SCHEMA IF NOT EXISTS staging;
    CREATE SCHEMA IF NOT EXISTS mart;
    CREATE SCHEMA IF NOT EXISTS ml_outputs;

    -- ── WHO GHO Indicators ───────────────────────────────────────
    -- One row = one indicator value for one country in one year
    -- Populated by: src/ingestion/who_gho_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.who_gho_indicators (
        id               SERIAL PRIMARY KEY,
        indicator_code   VARCHAR(100),
        indicator_name   TEXT,
        country_iso3     CHAR(3),
        year             INTEGER,
        dimension_type   VARCHAR(50),     -- e.g. 'SEX' or 'AGEGROUP'
        dimension_value  VARCHAR(50),     -- e.g. 'MLE', 'FMLE', 'BTSX'
        numeric_value    NUMERIC(15, 4),
        display_value    TEXT,
        comments         TEXT,
        ingested_at      TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_who_country
        ON raw.who_gho_indicators(country_iso3);
    CREATE INDEX IF NOT EXISTS idx_who_indicator
        ON raw.who_gho_indicators(indicator_code);
    CREATE INDEX IF NOT EXISTS idx_who_year
        ON raw.who_gho_indicators(year);

    -- ── OWID COVID ───────────────────────────────────────────────
    -- One row = one country on one date
    -- ~350,000 rows total across ~200 countries × ~1,500 days
    -- Populated by: src/ingestion/owid_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.owid_covid (
        id                          SERIAL PRIMARY KEY,
        country_iso3                CHAR(3),
        location                    VARCHAR(200),
        continent                   VARCHAR(50),
        date                        DATE,
        total_cases                 BIGINT,
        new_cases                   INTEGER,
        new_cases_smoothed          NUMERIC(12, 2),  -- 7-day rolling average
        total_deaths                BIGINT,
        new_deaths                  INTEGER,
        new_deaths_smoothed         NUMERIC(12, 2),
        total_cases_per_million     NUMERIC(15, 4),
        total_deaths_per_million    NUMERIC(15, 4),
        reproduction_rate           NUMERIC(8, 4),   -- Rt: >1 means spreading
        icu_patients                INTEGER,
        hosp_patients               INTEGER,
        stringency_index            NUMERIC(6, 2),   -- govt response 0-100
        population                  BIGINT,
        gdp_per_capita              NUMERIC(15, 2),
        median_age                  NUMERIC(5, 1),
        life_expectancy             NUMERIC(6, 2),
        human_development_index     NUMERIC(6, 4),
        ingested_at                 TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_covid_country
        ON raw.owid_covid(country_iso3);
    CREATE INDEX IF NOT EXISTS idx_covid_date
        ON raw.owid_covid(date);
    -- Composite index: queries filtering both country AND date use this
    CREATE INDEX IF NOT EXISTS idx_covid_country_date
        ON raw.owid_covid(country_iso3, date);

    -- ── OWID Vaccinations ────────────────────────────────────────
    -- One row = vaccination progress for one country on one date
    -- Populated by: src/ingestion/owid_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.owid_vaccinations (
        id                                  SERIAL PRIMARY KEY,
        country_iso3                        CHAR(3),
        location                            VARCHAR(200),
        date                                DATE,
        total_vaccinations                  BIGINT,
        people_vaccinated                   BIGINT,
        people_fully_vaccinated             BIGINT,
        total_boosters                      BIGINT,
        daily_vaccinations                  INTEGER,  -- 7-day smoothed
        total_vaccinations_per_hundred      NUMERIC(8, 2),
        people_vaccinated_per_hundred       NUMERIC(8, 2),
        people_fully_vaccinated_per_hundred NUMERIC(8, 2),
        total_boosters_per_hundred          NUMERIC(8, 2),
        ingested_at                         TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_vacc_country
        ON raw.owid_vaccinations(country_iso3);
    CREATE INDEX IF NOT EXISTS idx_vacc_date
        ON raw.owid_vaccinations(date);

    -- ── CDC Wonder Mortality ─────────────────────────────────────
    -- US mortality data by state, cause, age group, year
    -- Populated by: src/ingestion/cdc_wonder_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.cdc_wonder_mortality (
        id             SERIAL PRIMARY KEY,
        state          VARCHAR(100),
        year           INTEGER,
        cause_of_death VARCHAR(200),
        icd10_code     VARCHAR(20),   -- e.g. 'I21' = acute myocardial infarction
        deaths         INTEGER,
        population     BIGINT,
        crude_rate     NUMERIC(10, 4),  -- deaths per 100,000 population
        ingested_at    TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_cdc_state
        ON raw.cdc_wonder_mortality(state);
    CREATE INDEX IF NOT EXISTS idx_cdc_year
        ON raw.cdc_wonder_mortality(year);

    -- ── disease.sh Live Feed ─────────────────────────────────────
    -- Snapshot of global live case counts — updated every 15 minutes
    -- Populated by: src/ingestion/disease_sh_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.disease_sh_live (
        id                  SERIAL PRIMARY KEY,
        country             VARCHAR(200),
        country_iso3        CHAR(3),
        continent           VARCHAR(50),
        snapshot_ts         TIMESTAMP,
        active_cases        BIGINT,
        cases_today         INTEGER,
        deaths_today        INTEGER,
        recovered_today     INTEGER,
        total_cases         BIGINT,
        total_deaths        BIGINT,
        total_recovered     BIGINT,
        critical            INTEGER,
        cases_per_million   NUMERIC(12, 2),
        deaths_per_million  NUMERIC(12, 2),
        ingested_at         TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_live_country
        ON raw.disease_sh_live(country_iso3);
    CREATE INDEX IF NOT EXISTS idx_live_ts
        ON raw.disease_sh_live(snapshot_ts);

    -- ── ECDC EU Disease Surveillance ─────────────────────────────
    -- EU infectious disease weekly surveillance reports
    -- Populated by: src/ingestion/ecdc_ingest.py (Day 2)
    CREATE TABLE IF NOT EXISTS raw.ecdc_surveillance (
        id              SERIAL PRIMARY KEY,
        disease         VARCHAR(200),
        country         VARCHAR(100),
        country_iso3    CHAR(3),
        year            INTEGER,
        week            INTEGER,
        cases           INTEGER,
        deaths          INTEGER,
        population      BIGINT,
        rate_per_100k   NUMERIC(10, 4),
        report_date     DATE,
        ingested_at     TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_ecdc_country
        ON raw.ecdc_surveillance(country_iso3);
    CREATE INDEX IF NOT EXISTS idx_ecdc_disease
        ON raw.ecdc_surveillance(disease);

    -- ── ML Model Predictions ─────────────────────────────────────
    -- All 6 ML models write their outputs here (Day 4)
    -- JSONB column stores input features — queryable with PostgreSQL JSON operators
    CREATE TABLE IF NOT EXISTS ml_outputs.model_predictions (
        id              SERIAL PRIMARY KEY,
        model_name      VARCHAR(100),
        model_version   VARCHAR(50),
        country_iso3    CHAR(3),
        prediction_date DATE,
        prediction      NUMERIC(15, 6),
        confidence_low  NUMERIC(15, 6),
        confidence_high NUMERIC(15, 6),
        features_json   JSONB,
        predicted_at    TIMESTAMP DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_pred_model
        ON ml_outputs.model_predictions(model_name);
    CREATE INDEX IF NOT EXISTS idx_pred_country
        ON ml_outputs.model_predictions(country_iso3);
    """

    logger.info("Connecting to PostgreSQL...")

    # text() wraps raw SQL strings for SQLAlchemy
    # with engine.connect() opens a connection from the pool
    # connection.commit() finalises the transaction
    with engine.connect() as connection:
        connection.execute(text(ddl))
        connection.commit()

    logger.success("All schemas and tables created successfully")
    logger.info("Schemas: raw, staging, mart, ml_outputs")
    logger.info("Tables:  who_gho_indicators, owid_covid, owid_vaccinations,")
    logger.info("         cdc_wonder_mortality, disease_sh_live, ecdc_surveillance,")
    logger.info("         model_predictions")


if __name__ == "__main__":
    initialise_database()