"""A deterministic pawn-lending business.

The whole history is generated up front from one seed, as a timeline of timestamped facts. The other
simulator modules replay that timeline one day at a time, so running a day twice always produces the
same source data, and tests know the right answer in advance.

Timestamps are naive and in Vietnam local time.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from functools import lru_cache

import numpy as np
import pandas as pd

from simulator import reference as ref

START = np.datetime64("2025-07-01")
END = np.datetime64("2027-06-30")
DAY = np.timedelta64(1, "D")
CONTRACTS_PER_DAY = 85
TET = (np.datetime64("2026-02-17"), np.datetime64("2027-02-06"))  # lunar new year: demand peaks, then shops close

GOOD, LATE, DEFAULT = 0, 1, 2


@dataclass(frozen=True)
class World:
    branches: pd.DataFrame
    products: pd.DataFrame
    customers: pd.DataFrame  # one row per customer version
    contracts: pd.DataFrame
    installments: pd.DataFrame
    payments: pd.DataFrame

    def changes(self, table: str, after: pd.Timestamp, until: pd.Timestamp) -> pd.DataFrame:
        """Rows of an OLTP table that were inserted or updated in (after, until], as they look at `until`."""
        return getattr(self, f"_{table}")(after, until)

    def _branches(self, after, until):
        return self.branches[_within(self.branches.updated_at, after, until)]

    def _products(self, after, until):
        return self.products[_within(self.products.updated_at, after, until)]

    def _customers(self, after, until):
        rows = self.customers[_within(self.customers.updated_at, after, until)]
        return rows.drop_duplicates("customer_id", keep="last")

    def _contracts(self, after, until):
        c = self.contracts
        closed = c.closed_at.notna() & (c.closed_at <= until)
        rows = c[_within(c.created_at, after, until) | (closed & (c.closed_at > after))].copy()
        closed = closed.loc[rows.index]
        rows["status"] = np.where(closed, rows.final_status, "ACTIVE")
        rows["closed_date"] = rows.closed_at.where(closed).dt.normalize()
        rows["written_off_amount"] = rows.written_off_amount.where(closed, 0)
        rows["updated_at"] = rows.closed_at.where(closed, rows.created_at)
        return rows.drop(columns=["closed_at", "final_status", "applied_at"])

    def _installments(self, after, until):
        i = self.installments
        revised = i.revised_at.notna() & (i.revised_at <= until)
        rows = i[_within(i.created_at, after, until) | (revised & (i.revised_at > after))].copy()
        revised = revised.loc[rows.index]
        # Settling early or liquidating makes the remaining principal due at once, without further interest.
        rows["due_date"] = rows.due_date.where(~revised, rows.revised_at.dt.normalize())
        rows["interest_due"] = rows.interest_due.where(~revised, 0)
        rows["fee_due"] = rows.fee_due.where(~revised, 0)
        rows["updated_at"] = rows.revised_at.where(revised, rows.created_at)
        return rows.drop(columns=["revised_at"])

    def _payments(self, after, until):
        p = self.payments
        voided = p.voided_at.notna() & (p.voided_at <= until)
        rows = p[_within(p.created_at, after, until) | (voided & (p.voided_at > after))].copy()
        voided = voided.loc[rows.index]
        rows["status"] = np.where(voided, "VOIDED", "POSTED")
        rows["updated_at"] = rows.voided_at.where(voided, rows.created_at)
        return rows.drop(columns=["voided_at"])


@lru_cache(maxsize=2)
def build(seed: int = 88, scale: float = 1.0) -> World:
    branches = _build_branches(seed, scale)
    products = _build_products()
    contracts, customers = _build_contracts(seed, scale, branches)
    installments = _build_schedule(contracts)
    contracts, installments, payments = _build_repayments(seed, contracts, installments, branches)
    contracts = contracts.drop(columns=["product_idx", "home_branch"])
    branches = branches.drop(columns=["weight", "risk"])
    return World(branches, products, customers, contracts, installments, payments)


@lru_cache(maxsize=2)
def prices(seed: int = 88) -> pd.DataFrame:
    """True market price per asset model (columns) and day (index)."""
    rng = _rng(seed, 1)
    days = np.arange(START, END + DAY)
    columns = {}
    for code, _, _, start, drift, vol in ref.ASSET_MODELS:
        steps = rng.normal(drift / 365, vol / np.sqrt(365), len(days))
        columns[code] = (start * np.exp(np.cumsum(steps)) / 10_000).round() * 10_000
    return pd.DataFrame(columns, index=pd.DatetimeIndex(days, name="price_date")).astype("int64")


# --- builders ---------------------------------------------------------------------------------------


def _build_branches(seed: int, scale: float) -> pd.DataFrame:
    rng = _rng(seed, 2)
    n = max(8, round(60 * scale))
    share = np.array([p[2] for p in ref.PROVINCES])
    province = np.sort(rng.choice(len(ref.PROVINCES), n, p=share / share.sum()))
    seq = pd.Series(province).groupby(province).cumcount() + 1
    opened = START - rng.integers(100, 2500, n)
    return pd.DataFrame(
        {
            "branch_id": np.arange(1, n + 1),
            "branch_code": [f"CN{i:03d}" for i in range(1, n + 1)],
            "branch_name": [f"{ref.PROVINCES[p][0]} {s}" for p, s in zip(province, seq, strict=True)],
            "province": [ref.PROVINCES[p][0] for p in province],
            "region": [ref.PROVINCES[p][1] for p in province],
            "opened_date": opened,
            "created_at": opened.astype("datetime64[s]"),
            "updated_at": opened.astype("datetime64[s]"),
            "weight": rng.lognormal(0, 0.5, n),
            "risk": rng.lognormal(0, 0.35, n),
        }
    )


def _build_products() -> pd.DataFrame:
    created = np.datetime64("2025-01-01T00:00:00")
    return pd.DataFrame(
        [
            (code, name, asset, interest, fee, ltv, min(terms), max(terms), created, created)
            for code, name, asset, interest, fee, ltv, terms, _, _ in ref.PRODUCTS
        ],
        columns=["product_code", "product_name", "asset_type", "monthly_interest_rate", "monthly_fee_rate", "max_ltv",
                 "min_term_months", "max_term_months", "created_at", "updated_at"],
    )


def _build_contracts(seed: int, scale: float, branches: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = _rng(seed, 3)
    days = np.arange(START, END + DAY)
    n = int(CONTRACTS_PER_DAY * len(days) * scale)

    # Demand grows over time, dips on Sundays, peaks before Tet and stops during it.
    demand = np.linspace(1.0, 1.6, len(days))
    demand[(days.astype("datetime64[D]").view("int64") + 3) % 7 == 6] *= 0.55
    for tet in TET:
        demand[(days >= tet - 21 * DAY) & (days < tet - 2 * DAY)] *= 1.4
        demand[(days >= tet - DAY) & (days < tet + 4 * DAY)] *= 0.05
    day = np.sort(rng.choice(len(days), n, p=demand / demand.sum()))
    created = np.sort(days[day].astype("datetime64[s]") + _office_seconds(rng, n))

    # 70% of contracts bring a new customer; the rest go to someone who borrowed before.
    is_new = rng.random(n) < 0.70
    is_new[0] = True
    known = np.cumsum(is_new)
    customer = np.where(is_new, known, 1 + (rng.random(n) * known).astype(int))

    weight = (branches.weight / branches.weight.sum()).to_numpy()
    home = rng.choice(branches.branch_id, known[-1], p=weight)
    branch = np.where(rng.random(n) < 0.12, rng.choice(branches.branch_id, n, p=weight), home[customer - 1])

    share = np.array([p[7] for p in ref.PRODUCTS])
    product = rng.choice(len(ref.PRODUCTS), n, p=share)
    model = np.empty(n, dtype=int)
    term = np.empty(n, dtype=int)
    for i, (_, _, asset, *_, terms, _, _) in enumerate(ref.PRODUCTS):
        rows = product == i
        options = [m for m, a in enumerate(ref.ASSET_MODELS) if a[1] == asset]
        model[rows] = rng.choice(options, rows.sum())
        term[rows] = rng.choice(terms, rows.sum())

    asset_type = np.array([p[2] for p in ref.PRODUCTS])[product]
    quantity = np.where(asset_type == "GOLD", rng.integers(1, 16, n), 1)
    created_day = created.astype("datetime64[D]")
    price = prices(seed).to_numpy()[(created_day - START).astype(int), model]
    appraised = _round_to(price * quantity * rng.uniform(0.75, 1.0, n), 10_000)
    max_ltv = np.array([p[5] for p in ref.PRODUCTS])[product]
    principal = np.maximum(_round_to(appraised * rng.uniform(0.45, 1.0, n) * max_ltv, 100_000), 1_000_000)

    channel = rng.choice(["BRANCH", "APP", "PARTNER"], n, p=[0.62, 0.28, 0.10])
    contract_id = np.arange(1, n + 1)
    is_app = channel == "APP"
    contracts = pd.DataFrame(
        {
            "contract_id": contract_id,
            "contract_no": [f"HD{d.item():%y%m%d}{i:06d}" for d, i in zip(created_day, contract_id, strict=True)],
            "customer_id": customer,
            "branch_id": branch,
            "product_code": np.array([p[0] for p in ref.PRODUCTS])[product],
            "asset_model_code": np.array([m[0] for m in ref.ASSET_MODELS])[model],
            "asset_quantity": quantity,
            "appraised_value": appraised,
            "principal": principal,
            "monthly_interest_rate": np.array([p[3] for p in ref.PRODUCTS])[product],
            "monthly_fee_rate": np.array([p[4] for p in ref.PRODUCTS])[product],
            "term_months": term,
            "disbursed_date": created_day.astype("datetime64[s]"),
            "maturity_date": _add_months(created_day, term).astype("datetime64[s]"),
            "channel": channel,
            "application_id": pd.Series([_application_id(seed, i) for i in contract_id]).where(is_app),
            "created_at": created,
            "applied_at": pd.Series(created - rng.integers(3600, 48 * 3600, n)).where(is_app),
            "product_idx": product,
            "home_branch": home[customer - 1],
        }
    )
    first = contracts[is_new]
    customers = _build_customers(seed, first.created_at.to_numpy() - rng.integers(300, 1200, len(first)),
                                 branches.set_index("branch_id").province[first.home_branch].to_numpy())
    return contracts, customers


def _build_customers(seed: int, created: np.ndarray, province: np.ndarray) -> pd.DataFrame:
    """Customer versions: the row as first registered, then one row for every later change."""
    rng = _rng(seed, 4)
    n = len(created)
    gender = rng.choice(["M", "F"], n, p=[0.64, 0.36])
    surname = rng.choice(ref.SURNAMES, n, p=ref.SURNAME_WEIGHTS)
    middle = np.where(gender == "M", rng.choice(ref.MIDDLE["M"], n), rng.choice(ref.MIDDLE["F"], n))
    given = np.where(gender == "M", rng.choice(ref.GIVEN["M"], n), rng.choice(ref.GIVEN["F"], n))
    name = pd.Series(surname) + " " + middle + " " + given
    birth = created.astype("datetime64[D]") - rng.integers(19 * 366, 62 * 365, n)
    # Prefix 999 is not a province code, so these can never be somebody's real ID number.
    national_id = pd.Series([f"999{x:09d}" for x in rng.choice(10**9, n, replace=False)])

    # 2% are people who registered a second time under a new customer number.
    twin = np.flatnonzero((rng.random(n) < 0.02) & (np.arange(n) > 10))
    original = (rng.random(len(twin)) * twin).astype(int)
    name[twin], national_id[twin] = name[original].to_numpy(), national_id[original].to_numpy()
    birth[twin], gender[twin] = birth[original], gender[original]

    # Typical data entry problems.
    messy = rng.random(n)
    name = name.where(messy >= 0.02, name.str.upper()).where(~((messy >= 0.02) & (messy < 0.04)), "  " + name + " ")
    national_id = national_id.where(rng.random(n) >= 0.01)
    birth = np.where(rng.random(n) < 0.003, created.astype("datetime64[D]") - 3000 * DAY, birth)

    base = pd.DataFrame(
        {
            "customer_id": np.arange(1, n + 1),
            "phone": _phones(rng, n),
            "address": _addresses(rng, n),
            "province": _spell_province(rng, province),
            "occupation": rng.choice(ref.OCCUPATIONS, n),
            "monthly_income": np.where(rng.random(n) < 0.08, -1, _incomes(rng, n)),  # -1: not provided
            "updated_at": created,
        }
    )
    # About 0.15% of customers change something each day.
    span = ((END + DAY).astype("datetime64[s]") - created.astype("datetime64[s]")).astype(int)
    who = np.repeat(np.arange(n), rng.poisson(0.0015 * span / 86400))
    m = len(who)
    day = created[who].astype("datetime64[D]") + DAY + (rng.random(m) * span[who] / 86400).astype(int)
    field = rng.random(m)
    moved = field < 0.45
    edits = pd.DataFrame(
        {
            "customer_id": who + 1,
            "phone": pd.Series(_phones(rng, m)).where((field >= 0.45) & (field < 0.70)),
            "address": pd.Series(_addresses(rng, m)).where(moved),
            "province": pd.Series(_spell_province(rng, province[who])).where(moved),
            "occupation": pd.Series(rng.choice(ref.OCCUPATIONS, m)).where(field >= 0.85),
            "monthly_income": pd.Series(_incomes(rng, m)).where(field >= 0.70),
            "updated_at": day.astype("datetime64[s]") + _office_seconds(rng, m),
        }
    )
    versions = pd.concat([base, edits]).sort_values(["customer_id", "updated_at"], ignore_index=True)
    filled = versions.groupby("customer_id")[["phone", "address", "province", "occupation", "monthly_income"]].ffill()
    versions[filled.columns] = filled
    versions["monthly_income"] = versions.monthly_income.where(versions.monthly_income >= 0)
    fixed = pd.DataFrame(
        {
            "customer_id": np.arange(1, n + 1),
            "full_name": name,
            "gender": gender,
            "date_of_birth": birth.astype("datetime64[s]"),
            "national_id": national_id,
            "created_at": created,
        }
    )
    return versions.merge(fixed, on="customer_id").sort_values("updated_at", ignore_index=True)


def _build_schedule(contracts: pd.DataFrame) -> pd.DataFrame:
    """Equal principal instalments, with interest and fee on the remaining principal."""
    row = np.repeat(np.arange(len(contracts)), contracts.term_months)
    c = contracts.iloc[row]
    k = c.groupby("contract_id").cumcount().to_numpy() + 1
    principal, term = c.principal.to_numpy(), c.term_months.to_numpy()
    base = principal // term // 1000 * 1000
    remaining = principal - base * (k - 1)
    return pd.DataFrame(
        {
            "contract_id": c.contract_id.to_numpy(),
            "installment_no": k,
            "due_date": _add_months(c.disbursed_date.to_numpy().astype("datetime64[D]"), k).astype("datetime64[s]"),
            "principal_due": np.where(k == term, remaining, base),
            "interest_due": _round_to(remaining * c.monthly_interest_rate.to_numpy(), 1000),
            "fee_due": _round_to(remaining * c.monthly_fee_rate.to_numpy(), 1000),
            "created_at": c.created_at.to_numpy(),
        }
    )


def _build_repayments(seed: int, contracts: pd.DataFrame, inst: pd.DataFrame, branches: pd.DataFrame):
    """Decide how every contract is repaid, and derive payments, schedule revisions and final statuses."""
    rng = _rng(seed, 5)
    n = len(contracts)
    term = contracts.term_months.to_numpy()
    risk = np.array([p[8] for p in ref.PRODUCTS])[contracts.product_idx]
    risk = risk * branches.set_index("branch_id").risk[contracts.branch_id].to_numpy()
    u = rng.random(n)
    p_default = np.clip(0.07 * risk, 0.01, 0.35)
    behaviour = np.select([u < p_default, u < p_default + 0.20], [DEFAULT, LATE], GOOD)

    paid_count = np.where(behaviour == DEFAULT, (rng.random(n) ** 1.3 * term).astype(int), term)
    settles = (behaviour == GOOD) & (rng.random(n) < 0.15)
    settle_no = np.where(settles, 1 + (rng.random(n) * (term - 1)).astype(int), 0)

    ci = inst.contract_id.to_numpy() - 1  # position of the contract of each instalment
    no = inst.installment_no.to_numpy()
    due = inst.due_date.to_numpy().astype("datetime64[D]")
    m = len(inst)
    on_time = np.clip(rng.normal(-1, 1.5, m).round(), -4, 5)
    slow = np.clip(rng.gamma(2.0, 9.0, m).round(), 1, 55)
    delay = np.where((behaviour[ci] == LATE) & (rng.random(m) < 0.45), slow, on_time).astype(int)
    paid_day = pd.Series((due + delay - START).astype(int)).groupby(ci).cummax().to_numpy()

    total = (inst.principal_due + inst.interest_due + inst.fee_due).to_numpy()
    principal_left = contracts.principal.to_numpy()[ci] - inst.groupby("contract_id").principal_due.cumsum().to_numpy()
    pays = (no <= paid_count[ci]) & ((settle_no[ci] == 0) | (no <= settle_no[ci]))
    amount = total + np.where(no == settle_no[ci], principal_left, 0)

    # 8% of the regular instalments are paid in two parts.
    split = pays & (rng.random(m) < 0.08) & (no != settle_no[ci])
    first_part = np.where(split, _round_to(amount * rng.uniform(0.4, 0.8, m), 1000), amount)
    methods = np.array(["CASH", "BANK_TRANSFER", "EWALLET", "PARTNER"])

    def payment_rows(rows, days, amounts):
        k = len(days)
        paid_at = (START + days).astype("datetime64[s]") + _office_seconds(rng, k)
        return pd.DataFrame({"contract_id": rows + 1, "paid_at": paid_at, "amount": amounts,
                             "method": rng.choice(methods, k, p=[0.42, 0.36, 0.17, 0.05])})

    parts = [
        payment_rows(ci[pays], paid_day[pays], first_part[pays]),
        payment_rows(ci[split], paid_day[split] + rng.integers(1, 7, split.sum()), (amount - first_part)[split]),
    ]

    # Defaulted contracts: the collateral is sold 60-130 days after the first missed instalment.
    first_missed = pd.Series(due).where((no == paid_count[ci] + 1) & (behaviour[ci] == DEFAULT)).groupby(ci).first()
    sold = (behaviour == DEFAULT) & (rng.random(n) < 0.85)
    sold_day = (first_missed.to_numpy().astype("datetime64[D]") + rng.integers(60, 131, n) - START).astype("int64")
    sold_date = START + np.where(sold, sold_day, 0)
    unpaid = sold[ci] & (no > paid_count[ci])
    owed = np.where(due <= sold_date[ci], total, inst.principal_due.to_numpy()) * unpaid
    owed = np.bincount(ci, owed, n)
    principal_owed = np.bincount(ci, inst.principal_due.to_numpy() * unpaid, n)
    recovered = np.minimum(_round_to(principal_owed * rng.uniform(0.55, 1.20, n), 1000), owed).astype("int64")
    sale = payment_rows(np.flatnonzero(sold), sold_day[sold], recovered[sold])
    sale["method"] = "LIQUIDATION"

    payments = pd.concat([*parts, sale], ignore_index=True)
    payments["voided_at"] = pd.NaT
    # 0.8% are keyed in wrongly: voided within about a day and entered again.
    wrong = (rng.random(len(payments)) < 0.008) & (payments.method != "LIQUIDATION")
    redo = payments[wrong].copy()
    redo["paid_at"] = redo.paid_at + pd.to_timedelta(rng.integers(3600, 26 * 3600, len(redo)), unit="s")
    payments["voided_at"] = payments.voided_at.astype("datetime64[s]")
    payments.loc[wrong, "voided_at"] = redo.paid_at - pd.Timedelta(minutes=5)
    payments = pd.concat([payments, redo], ignore_index=True)

    last_payment = payments[payments.voided_at.isna()].groupby("contract_id").paid_at.max()
    last_payment = last_payment.reindex(contracts.contract_id).to_numpy()
    finished = sold | (behaviour != DEFAULT)
    contracts = contracts.assign(
        closed_at=pd.Series(last_payment).where(finished),
        final_status=np.where(sold, "LIQUIDATED", "CLOSED"),
        written_off_amount=np.where(sold, owed - recovered, 0).astype("int64"),
    )

    # Instalments that were not due yet when the contract ended early become due on that day.
    closed_at = contracts.closed_at.to_numpy()[ci]
    revised = (settles[ci] & (no > settle_no[ci])) | (sold[ci] & (due > sold_date[ci]))
    inst = inst.assign(revised_at=pd.Series(closed_at).where(revised))

    payments = payments[payments.paid_at < END + DAY].sort_values("paid_at", ignore_index=True)
    payments.insert(0, "payment_id", np.arange(1, len(payments) + 1))
    payments["created_at"] = payments.paid_at
    return contracts, inst, payments


# --- helpers ----------------------------------------------------------------------------------------


def _rng(seed: int, stream: int) -> np.random.Generator:
    """An independent random stream per topic, so changing one topic does not reshuffle the others."""
    return np.random.default_rng([seed, stream])


def _within(ts: pd.Series, after, until) -> pd.Series:
    return (ts > after) & (ts <= until)


def _round_to(x, unit: int) -> np.ndarray:
    return (np.round(np.asarray(x) / unit) * unit).astype("int64")


def _office_seconds(rng: np.random.Generator, n: int) -> np.ndarray:
    """Seconds after midnight, between 08:00 and 20:00."""
    return (8 * 3600 + rng.beta(2, 2, n) * 12 * 3600).astype("int64")


def _add_months(day: np.ndarray, months: np.ndarray) -> np.ndarray:
    """Add calendar months, clamping to the last day of shorter months."""
    month = day.astype("datetime64[M]")
    offset = (day - month.astype("datetime64[D]")).astype(int)
    target = month + months
    last = ((target + np.timedelta64(1, "M")).astype("datetime64[D]") - target.astype("datetime64[D]")).astype(int) - 1
    return target.astype("datetime64[D]") + np.minimum(offset, last)


def _application_id(seed: int, contract_id: int) -> str:
    digest = hashlib.md5(f"{seed}|{contract_id}".encode(), usedforsecurity=False).hexdigest()
    return f"APP-{digest[:10]}"


def _phones(rng: np.random.Generator, n: int) -> list[str]:
    prefix = rng.choice(["3", "5", "7", "8", "9"], n)
    body = rng.integers(0, 10**8, n)
    style = rng.random(n)
    out = []
    for p, b, s in zip(prefix, body, style, strict=True):
        digits = f"{p}{b:08d}"
        if s < 0.80:
            out.append("0" + digits)
        elif s < 0.88:
            out.append("+84" + digits)
        elif s < 0.93:
            out.append(f"0{digits[:3]}.{digits[3:6]}.{digits[6:]}")
        elif s < 0.995:
            out.append(f"84 {digits[:3]} {digits[3:6]} {digits[6:]}")
        else:
            out.append("0" + digits[:-2])  # too short to be valid
    return out


def _addresses(rng: np.random.Generator, n: int) -> list[str]:
    street = rng.choice(ref.STREETS, n)
    return [f"{no} {s}" for no, s in zip(rng.integers(1, 400, n), street, strict=True)]


def _incomes(rng: np.random.Generator, n: int) -> np.ndarray:
    return np.maximum(_round_to(rng.lognormal(16.1, 0.4, n), 100_000), 3_000_000)


def _spell_province(rng: np.random.Generator, province: np.ndarray) -> list[str]:
    spellings = {p[0]: p[3] for p in ref.PROVINCES}
    dirty = rng.random(len(province)) < 0.15
    pick = rng.random(len(province))
    return [spellings[p][int(u * len(spellings[p]))] if d else p
            for p, d, u in zip(province, dirty, pick, strict=True)]
