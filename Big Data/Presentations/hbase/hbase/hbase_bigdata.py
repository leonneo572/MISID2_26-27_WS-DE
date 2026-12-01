"""
Generate a large synthetic dataset, load it into a local HBase 2.5.x (Thrift1),
read it back and analyse it with pandas.

Usage
  python hbase_bigdata.py                         # 5,000 users / 100,000 events
  python hbase_bigdata.py --users 20000 --events 500000
  python hbase_bigdata.py --dry-run               # no HBase, pandas part only
  python hbase_bigdata.py --transport framed --protocol binary --port 9090

Tables
  users   row key: u<8-digit id>              families: info, stats
  events  row key: u<id>#<epoch-ms>#<seq>     family:   ev
"""
import argparse
import time

import numpy as np
import pandas as pd

p = argparse.ArgumentParser()
p.add_argument("--host", default="localhost")
p.add_argument("--port", type=int, default=9090)
p.add_argument("--transport", default="buffered", choices=["buffered", "framed"])
p.add_argument("--protocol", default="binary", choices=["binary", "compact"])
p.add_argument("--users", type=int, default=5_000)
p.add_argument("--events", type=int, default=100_000)
p.add_argument("--seed", type=int, default=42)
p.add_argument("--chunk", type=int, default=5_000, help="rows per batch / scan batch")
p.add_argument("--dry-run", action="store_true", help="skip HBase, use generated frames")
args = p.parse_args()

pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 30)
pd.set_option("display.float_format", lambda v: f"{v:,.2f}")
rng = np.random.default_rng(args.seed)


# =====================================================================
# 1. GENERATE DATA
# =====================================================================
def generate_users(n):
    first = np.array(["Mohamed", "Yahya", "Oueiss", "Youmna", "Amine", "Sarra", "Youssef", "Ines", "Mehdi",
                      "Yasmine", "Karim", "Nour", "Hatem", "Rim", "Walid", "Salma"])
    last = np.array(["Hammami", "Tahri", "Hessini", "Gharbi", "Jlassi", "Mansouri", "Haddad",
                     "Chaabane", "Sassi", "Dridi"])
    cities = np.array(["Zaghouan", "Sidi Bouzid", "Tunis", "Sfax", "Sousse", "Ariana", "Bizerte", "Nabeul"])
    city_p = np.array([.30, .18, .14, .10, .08, .07, .07, .06])
    plans = np.array(["free", "basic", "pro", "enterprise"])
    plan_p = np.array([.55, .25, .15, .05])

    ids = np.arange(1, n + 1)
    df = pd.DataFrame({
        "user_id": ids,
        "name": rng.choice(first, n) + " " + rng.choice(last, n),
        "city": rng.choice(cities, n, p=city_p),
        "age": np.clip(rng.normal(34, 11, n).round(), 16, 80).astype(int),
        "plan": rng.choice(plans, n, p=plan_p),
        "signup_date": pd.Timestamp("2024-01-01") + pd.to_timedelta(rng.integers(0, 600, n), unit="D"),
    })
    df["email"] = df["name"].str.lower().str.replace(" ", ".") + df["user_id"].astype(str) + "@example.com"
    df.loc[rng.random(n) < 0.08, "email"] = np.nan          # ~8% missing e-mails
    return df


def generate_events(n, users):
    types = np.array(["view", "click", "add_to_cart", "purchase", "refund"])
    type_p = np.array([.55, .25, .10, .08, .02])
    devices = np.array(["mobile", "desktop", "tablet"])
    dev_p = np.array([.62, .30, .08])

    # events come in bursts ("sessions"): ~6 events within 25 minutes
    n_sess = max(1, n // 6)
    s_user = rng.choice(users["user_id"].to_numpy(), n_sess)
    s_signup = users.set_index("user_id").loc[s_user, "signup_date"].to_numpy()
    s_start = pd.to_datetime(s_signup) + pd.to_timedelta(rng.integers(0, 400 * 24 * 3600, n_sess), unit="s")
    sess = rng.integers(0, n_sess, n)
    uid = s_user[sess]
    ts = s_start[sess] + pd.to_timedelta(rng.integers(0, 25 * 60, n), unit="s")
    etype = rng.choice(types, n, p=type_p)
    amount = np.where(etype == "purchase", rng.gamma(2.5, 30, n),
                      np.where(etype == "refund", -rng.gamma(2.0, 25, n), 0.0)).round(2)
    df = pd.DataFrame({"user_id": uid, "ts": ts, "type": etype,
                       "device": rng.choice(devices, n, p=dev_p), "amount": amount})
    df["seq"] = np.arange(n)
    return df


t0 = time.time()
users_df = generate_users(args.users)
events_df = generate_events(args.events, users_df)
print(f"[gen] {len(users_df):,} users, {len(events_df):,} events in {time.time() - t0:.1f}s")


# =====================================================================
# 2. LOAD INTO HBASE
# =====================================================================
def user_key(uid):
    return f"u{int(uid):08d}"


def load_to_hbase(conn):
    import happybase
    for name, fams in {"users": {"info": dict(max_versions=1), "stats": dict(max_versions=1)},
                       "events": {"ev": dict(max_versions=1)}}.items():
        if name.encode() in conn.tables():           # fresh start for a reproducible demo
            conn.disable_table(name)
            conn.delete_table(name)
        conn.create_table(name, fams)

    # ---- users
    t = conn.table("users")
    t0 = time.time()
    with t.batch(batch_size=args.chunk) as b:
        for r in users_df.itertuples(index=False):
            cols = {"info:name": r.name, "info:city": r.city, "info:age": str(r.age),
                    "info:plan": r.plan, "info:signup": r.signup_date.strftime("%Y-%m-%d")}
            if isinstance(r.email, str):                  # sparse column: skip NaN
                cols["info:email"] = r.email
            b.put(user_key(r.user_id), cols)
    print(f"[load] users  -> {time.time() - t0:.1f}s")

    # ---- events
    t = conn.table("events")
    t0 = time.time()
    with t.batch(batch_size=args.chunk) as b:
        for r in events_df.itertuples(index=False):
            key = f"{user_key(r.user_id)}#{int(r.ts.timestamp() * 1000)}#{r.seq:08d}"
            b.put(key, {"ev:type": r.type, "ev:device": r.device,
                        "ev:amount": f"{r.amount:.2f}", "ev:ts": r.ts.strftime("%Y-%m-%d %H:%M:%S")})
    print(f"[load] events -> {time.time() - t0:.1f}s")


def scan_to_df(table, columns=None, **kw):
    """Scan an HBase table into a flat DataFrame ('family:qualifier' -> 'qualifier')."""
    recs = []
    for key, data in table.scan(columns=columns, batch_size=args.chunk, scan_batching=args.chunk, **kw):
        row = {"row_key": key.decode()}
        row.update({c.decode().split(":", 1)[1]: v.decode() for c, v in data.items()})
        recs.append(row)
    return pd.DataFrame(recs)


if args.dry_run:
    print("[dry-run] skipping HBase, using generated frames")
    u = users_df.assign(age=users_df["age"].astype(str), signup=users_df["signup_date"].dt.strftime("%Y-%m-%d"))
    users_raw = u[["user_id", "name", "city", "age", "plan", "signup", "email"]].copy()
    users_raw["row_key"] = users_raw["user_id"].map(user_key)
    users_raw = users_raw.drop(columns="user_id")
    events_raw = events_df.assign(
        row_key=lambda d: d["user_id"].map(user_key) + "#" + (d["ts"].astype("int64") // 10**6).astype(str)
        + "#" + d["seq"].map("{:08d}".format),
        amount=lambda d: d["amount"].map("{:.2f}".format),
        ts=lambda d: d["ts"].dt.strftime("%Y-%m-%d %H:%M:%S"))[["row_key", "type", "device", "amount", "ts"]]
else:
    print("[true-run] using data from HBase")
    import happybase
    conn = happybase.Connection(args.host, port=args.port, transport=args.transport,
                                protocol=args.protocol, timeout=120_000)
    conn.open()
    load_to_hbase(conn)
    t0 = time.time()
    users_raw = scan_to_df(conn.table("users"))
    events_raw = scan_to_df(conn.table("events"))
    print(f"[scan] {len(users_raw):,} users + {len(events_raw):,} events read back in {time.time() - t0:.1f}s")

    # example of a server-side prefix scan: all events of one user
    one = scan_to_df(conn.table("events"), row_prefix=user_key(1).encode())
    print(f"[scan] prefix scan for {user_key(1)}: {len(one)} events")
    conn.close()


# =====================================================================
# 3. CLEAN / TYPE THE DATA (HBase returns only strings)
# =====================================================================
users = users_raw.copy()
users["user_id"] = users["row_key"].str[1:].astype(int)
users["age"] = pd.to_numeric(users["age"])
users["signup"] = pd.to_datetime(users["signup"])
users["plan"] = pd.Categorical(users["plan"], ["free", "basic", "pro", "enterprise"], ordered=True)
users["city"] = users["city"].astype("category")
users["email"] = users["email"].fillna("unknown@missing")
users = users.drop(columns="row_key").set_index("user_id").sort_index()

events = events_raw.copy()
events["user_id"] = events["row_key"].str.extract(r"^u(\d+)#", expand=False).astype(int)
events["amount"] = pd.to_numeric(events["amount"])
events["ts"] = pd.to_datetime(events["ts"])
for c in ("type", "device"):
    events[c] = events[c].astype("category")
events = events.drop(columns="row_key").sort_values("ts").reset_index(drop=True)

print("\n=== users.info() ===")
users.info()
print("\n=== users.describe() ===")
print(users.describe(include="all"))
print("\n=== events.head() ===")
print(events.head())


# =====================================================================
# 4. PANDAS ANALYSIS
# =====================================================================
def title(s):
    print(f"\n{'=' * 8} {s} {'=' * 8}")


# ---- 4.1 merge + derived columns
df = events.merge(users[["city", "age", "plan", "signup"]], left_on="user_id", right_index=True, how="left")
df["age_band"] = pd.cut(df["age"], [0, 24, 34, 44, 54, 120], labels=["<25", "25-34", "35-44", "45-54", "55+"])
df["days_since_signup"] = (df["ts"] - df["signup"]).dt.days
df["month"] = df["ts"].dt.to_period("M")

# ---- 4.2 event mix
title("Event type distribution (%)")
print((df["type"].value_counts(normalize=True) * 100).round(2))

# ---- 4.3 revenue by city (groupby + named aggregation)
purch = df[df["type"] == "purchase"]
title("Purchases by city")
by_city = (purch.groupby("city", observed=True)
           .agg(orders=("amount", "size"), revenue=("amount", "sum"),
                avg_order=("amount", "mean"), buyers=("user_id", "nunique"))
           .assign(rev_per_buyer=lambda d: d["revenue"] / d["buyers"])
           .sort_values("revenue", ascending=False))
print(by_city)

# ---- 4.4 pivot: plan x device revenue
title("Revenue: plan x device (pivot_table)")
print(purch.pivot_table(index="plan", columns="device", values="amount",
                        aggfunc="sum", observed=True, margins=True))

# ---- 4.5 crosstab: age band x event type (row %)
title("Event type by age band (crosstab, row %)")
print((pd.crosstab(df["age_band"], df["type"], normalize="index") * 100).round(1))

# ---- 4.6 time series: monthly revenue + growth, 7-day rolling mean
title("Monthly net revenue (purchases + refunds) and MoM growth")
monthly = df.groupby("month")["amount"].sum().to_frame("net_revenue")
monthly["mom_%"] = monthly["net_revenue"].pct_change() * 100
print(monthly)

daily = df.set_index("ts")["amount"].resample("D").sum()
roll = daily.rolling(7).mean()
title("Last 7 days: daily revenue vs 7-day rolling mean")
print(pd.DataFrame({"daily": daily, "rolling_7d": roll}).tail(7))

weekly_conv = (df.set_index("ts")
               .groupby([pd.Grouper(freq="W"), "type"], observed=True).size()
               .unstack(fill_value=0))
weekly_conv["conv_rate_%"] = weekly_conv["purchase"] / weekly_conv["view"] * 100
title("Weekly view -> purchase conversion (last 5 weeks)")
print(weekly_conv.tail(5))

# ---- 4.7 top customers + RFM-style table
now = df["ts"].max()
rfm = (purch.groupby("user_id")
       .agg(recency_days=("ts", lambda s: (now - s.max()).days),
            frequency=("amount", "size"), monetary=("amount", "sum")))
rfm["R"] = pd.qcut(rfm["recency_days"], 4, labels=[4, 3, 2, 1]).astype(int)
rfm["F"] = pd.qcut(rfm["frequency"].rank(method="first"), 4, labels=[1, 2, 3, 4]).astype(int)
rfm["M"] = pd.qcut(rfm["monetary"].rank(method="first"), 4, labels=[1, 2, 3, 4]).astype(int)
rfm["score"] = rfm[["R", "F", "M"]].sum(axis=1)
title("Top 10 customers (RFM score, then revenue)")
print(rfm.sort_values(["score", "monetary"], ascending=False).head(10).join(users[["name", "city", "plan"]]))

# ---- 4.8 cohort: signup month x months since signup -> active users
df["cohort"] = df["signup"].dt.to_period("M")
df["age_m"] = (df["month"] - df["cohort"]).apply(lambda x: x.n)
cohort = (df[df["age_m"].between(0, 5)]
          .groupby(["cohort", "age_m"])["user_id"].nunique().unstack(fill_value=0))
size = users.groupby(users["signup"].dt.to_period("M")).size()
title("Cohort retention (% of cohort active, first 6 months, first 8 cohorts)")
print((cohort.div(size, axis=0) * 100).round(1).head(8))

# ---- 4.9 outliers (z-score / IQR) on purchase amounts
q1, q3 = purch["amount"].quantile([.25, .75])
upper = q3 + 1.5 * (q3 - q1)
title("Outlier purchases (IQR rule)")
print(f"upper fence = {upper:.2f}; {int((purch['amount'] > upper).sum()):,} outliers "
      f"({(purch['amount'] > upper).mean() * 100:.2f}% of purchases)")
print(purch.nlargest(5, "amount")[["user_id", "ts", "amount", "city", "plan"]])

# ---- 4.10 sessions: gap > 30 min starts a new session (groupby + shift + cumsum)
s = df.sort_values(["user_id", "ts"])
new_sess = (s.groupby("user_id")["ts"].diff() > pd.Timedelta("30min")) | s["user_id"].ne(s["user_id"].shift())
s["session_id"] = new_sess.cumsum()
title("Sessionisation (30 min gap)")
sess = s.groupby("session_id").agg(events=("ts", "size"), start=("ts", "min"), end=("ts", "max"))
sess["minutes"] = (sess["end"] - sess["start"]).dt.total_seconds() / 60
print(f"{len(sess):,} sessions; median {sess['events'].median():.0f} events, "
      f"mean duration {sess['minutes'].mean():.1f} min")

# ---- 4.11 export
out = "hbase_analysis"
by_city.to_csv(f"{out}_by_city.csv")
monthly.to_csv(f"{out}_monthly.csv")
rfm.to_csv(f"{out}_rfm.csv")
print(f"\nExported {out}_by_city.csv, {out}_monthly.csv, {out}_rfm.csv")
