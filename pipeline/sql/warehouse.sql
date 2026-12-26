-- Landing zone and operational tables. The modelled layers (staging, intermediate, marts) belong to dbt.
create schema if not exists raw;
create schema if not exists ops;

-- ---------------------------------------------------------------------------------------------------
-- raw: every version the source ever showed us, never updated in place.
-- The key is the source key plus updated_at, so loading the same extract twice changes nothing.
-- Columns starting with an underscore are added by the pipeline.
-- ---------------------------------------------------------------------------------------------------
create table if not exists raw.branches (
    branch_id int, branch_code text, branch_name text, province text, region text, opened_date date,
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (branch_id, updated_at)
);

create table if not exists raw.products (
    product_code text, product_name text, asset_type text, monthly_interest_rate numeric(6, 4),
    monthly_fee_rate numeric(6, 4), max_ltv numeric(4, 2), min_term_months int, max_term_months int,
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (product_code, updated_at)
);

create table if not exists raw.customers (
    customer_id bigint, full_name text, gender char(1), date_of_birth date, national_id text, phone text,
    address text, province text, occupation text, monthly_income numeric(14, 0),
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (customer_id, updated_at)
);

create table if not exists raw.contracts (
    contract_id bigint, contract_no text, customer_id bigint, branch_id int, product_code text,
    asset_model_code text, asset_quantity int, appraised_value numeric(16, 0), principal numeric(16, 0),
    monthly_interest_rate numeric(6, 4), monthly_fee_rate numeric(6, 4), term_months int,
    disbursed_date date, maturity_date date, channel text, application_id text, status text,
    closed_date date, written_off_amount numeric(16, 0),
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (contract_id, updated_at)
);

create table if not exists raw.installments (
    contract_id bigint, installment_no int, due_date date, principal_due numeric(16, 0),
    interest_due numeric(16, 0), fee_due numeric(16, 0),
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (contract_id, installment_no, updated_at)
);

create table if not exists raw.payments (
    payment_id bigint, contract_id bigint, paid_at timestamptz, amount numeric(16, 0), method text, status text,
    created_at timestamptz, updated_at timestamptz,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (payment_id, updated_at)
);

create table if not exists raw.market_prices (
    model_code text, price_date date, price numeric(16, 0) not null, currency text not null,
    _batch_date date not null, _loaded_at timestamptz not null default now(),
    primary key (model_code, price_date)
);

create table if not exists raw.app_events (
    event_id uuid primary key, event_type text not null, event_time timestamptz not null, device_id text not null,
    platform text not null, application_id text, properties jsonb not null,
    _source_ref text not null, _batch_date date not null, _loaded_at timestamptz not null default now()
);
create index if not exists app_events_time on raw.app_events (event_time);
create index if not exists app_events_batch on raw.app_events (_batch_date);

-- Written by the Spark job, one session_date at a time.
create table if not exists raw.app_sessions (
    session_id text primary key, session_date date not null, device_id text not null, platform text not null,
    started_at timestamptz not null, ended_at timestamptz not null, event_count int not null,
    duration_seconds int not null, furthest_step int not null, application_id text, product_code text
);
create index if not exists app_sessions_date on raw.app_sessions (session_date);

-- ---------------------------------------------------------------------------------------------------
-- ops: what ran, how far each source has been read, and what went wrong.
-- ---------------------------------------------------------------------------------------------------
create table if not exists ops.pipeline_runs (
    run_id bigint generated always as identity primary key,
    step text not null, business_date date not null, status text not null,
    started_at timestamptz not null default clock_timestamp(), finished_at timestamptz,
    rows_read bigint, rows_written bigint, rows_rejected bigint, message text
);
create index if not exists pipeline_runs_step on ops.pipeline_runs (step, business_date);

create table if not exists ops.watermarks (
    source text primary key, loaded_until timestamptz not null, updated_at timestamptz not null default now()
);

create table if not exists ops.quarantine (
    source text not null, record_ref text not null, business_date date not null, reason text not null,
    payload text, created_at timestamptz not null default now(),
    primary key (source, record_ref)
);

create table if not exists ops.dq_results (
    business_date date not null, check_name text not null, origin text not null, severity text not null,
    passed boolean not null, observed text, expected text, checked_at timestamptz not null default now(),
    primary key (business_date, check_name)
);

create table if not exists ops.alerts (
    alert_id bigint generated always as identity primary key, severity text not null, source text not null,
    business_date date, message text not null, created_at timestamptz not null default now()
);

create table if not exists ops.daily_brief (
    business_date date primary key, headline text not null, body text not null, written_by text not null,
    input_tokens int, output_tokens int, created_at timestamptz not null default now()
);

-- Report users can read the marts and nothing else: raw holds personal data.
do $$
begin
    if not exists (select from pg_roles where rolname = 'analyst') then
        create role analyst nologin;
    end if;
end $$;
