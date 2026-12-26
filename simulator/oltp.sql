-- Core lending system (the source). Normalised, with constraints, as an application database would be.
create table if not exists branches (
    branch_id    int primary key,
    branch_code  text not null unique,
    branch_name  text not null,
    province     text not null,
    region       text not null,
    opened_date  date not null,
    created_at   timestamptz not null,
    updated_at   timestamptz not null
);

create table if not exists products (
    product_code           text primary key,
    product_name           text not null,
    asset_type             text not null,
    monthly_interest_rate  numeric(6, 4) not null,
    monthly_fee_rate       numeric(6, 4) not null,
    max_ltv                numeric(4, 2) not null,
    min_term_months        int not null,
    max_term_months        int not null,
    created_at             timestamptz not null,
    updated_at             timestamptz not null
);

create table if not exists customers (
    customer_id     bigint primary key,
    full_name       text not null,
    gender          char(1),
    date_of_birth   date,
    national_id     text,
    phone           text,
    address         text,
    province        text,
    occupation      text,
    monthly_income  numeric(14, 0),
    created_at      timestamptz not null,
    updated_at      timestamptz not null
);

create table if not exists contracts (
    contract_id            bigint primary key,
    contract_no            text not null unique,
    customer_id            bigint not null references customers,
    branch_id              int not null references branches,
    product_code           text not null references products,
    asset_model_code       text not null,
    asset_quantity         int not null,
    appraised_value        numeric(16, 0) not null check (appraised_value > 0),
    principal              numeric(16, 0) not null check (principal > 0),
    monthly_interest_rate  numeric(6, 4) not null,
    monthly_fee_rate       numeric(6, 4) not null,
    term_months            int not null,
    disbursed_date         date not null,
    maturity_date          date not null,
    channel                text not null check (channel in ('BRANCH', 'APP', 'PARTNER')),
    application_id         text,
    status                 text not null check (status in ('ACTIVE', 'CLOSED', 'LIQUIDATED')),
    closed_date            date,
    written_off_amount     numeric(16, 0) not null default 0,
    created_at             timestamptz not null,
    updated_at             timestamptz not null
);

create table if not exists installments (
    contract_id     bigint not null references contracts,
    installment_no  int not null,
    due_date        date not null,
    principal_due   numeric(16, 0) not null,
    interest_due    numeric(16, 0) not null,
    fee_due         numeric(16, 0) not null,
    created_at      timestamptz not null,
    updated_at      timestamptz not null,
    primary key (contract_id, installment_no)
);

create table if not exists payments (
    payment_id   bigint primary key,
    contract_id  bigint not null references contracts,
    paid_at      timestamptz not null,
    amount       numeric(16, 0) not null check (amount > 0),
    method       text not null,
    status       text not null check (status in ('POSTED', 'VOIDED')),
    created_at   timestamptz not null,
    updated_at   timestamptz not null
);

-- The daily extract filters on updated_at.
create index if not exists customers_updated_at on customers (updated_at);
create index if not exists contracts_updated_at on contracts (updated_at);
create index if not exists installments_updated_at on installments (updated_at);
create index if not exists payments_updated_at on payments (updated_at);
