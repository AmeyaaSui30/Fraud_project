"""
Dashboard for the Scala payment pipeline. Reads PostgreSQL only (tables: decisions, dead_letters).
Run: streamlit run dashboard.py
Data is synthetic; numbers shown here describe this local run, nothing more.
"""

import json
import os
import time
import uuid

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

PG_URL = os.getenv("PG_SQLALCHEMY_URL", "postgresql+psycopg://somsat:somsat@localhost:5433/somsat")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
RAW_TOPIC = "payments.raw"

# One color per verdict, used everywhere (cards, chart, table, scenario results).
VERDICT_COLORS = {"APPROVE": "#10B981", "REVIEW": "#F59E0B", "DECLINE": "#EF4444"}
ROW_BG = {"APPROVE": "rgba(16,185,129,0.12)", "REVIEW": "rgba(245,158,11,0.18)",
          "DECLINE": "rgba(239,68,68,0.22)"}

MUMBAI = (19.076, 72.877)
DELHI = (28.614, 77.209)

st.set_page_config(page_title="SOMSAT | Payment Decisions", page_icon="🛡️", layout="wide")
st.markdown("""
<style>
  .custom-card { background:#111827; border:1px solid #1F2937; border-radius:12px; padding:18px; margin-bottom:16px; }
  .metric-title { font-size:.8rem; color:#9CA3AF; text-transform:uppercase; letter-spacing:.05em; }
  .metric-value { font-size:1.7rem; font-weight:700; color:#F9FAFB; }
  .metric-sub { font-size:.75rem; color:#6B7280; margin-top:4px; }
  .pill { display:inline-block; padding:2px 10px; border-radius:999px; font-weight:700; font-size:.8rem; }
</style>""", unsafe_allow_html=True)


@st.cache_resource
def engine():
    return create_engine(PG_URL, pool_pre_ping=True)


@st.cache_resource
def producer():
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=[KAFKA], acks="all")


def query(sql: str, **params) -> pd.DataFrame:
    try:
        with engine().connect() as c:
            return pd.read_sql(text(sql), c, params=params)
    except Exception as e:  # DB down: show it instead of crashing the page
        st.error(f"PostgreSQL not reachable: {str(e).splitlines()[0]}")
        st.stop()


def card(col, title, value, sub, color="#F9FAFB"):
    col.markdown(f"""<div class="custom-card"><div class="metric-title">{title}</div>
        <div class="metric-value" style="color:{color}">{value}</div>
        <div class="metric-sub">{sub}</div></div>""", unsafe_allow_html=True)


def pill(verdict: str) -> str:
    c = VERDICT_COLORS.get(verdict, "#6B7280")
    return f'<span class="pill" style="background:{c}33;color:{c};border:1px solid {c}">{verdict}</span>'


def send_raw(key: str, value: bytes):
    """Sends one record to payments.raw keyed by user_id, as the Scala generator does."""
    producer().send(RAW_TOPIC, key=key.encode(), value=value)
    producer().flush()


# ---------------- Test scenarios ----------------
# Each scenario sends real records through Kafka and states what the pipeline SHOULD do.
# The results panel then checks PostgreSQL and shows PASS / FAIL / WAITING.

def _payment(tid, user, now_ms, amount=500.0, old_bal=20000.0, category="grocery",
             trust=0.9, loc=MUMBAI, event_offset_ms=0):
    return {"transaction_id": tid, "user_id": user, "amount": amount, "currency": "INR",
            "merchant_category": category, "channel": "UPI", "device_trust_score": trust,
            "old_balance": old_bal, "new_balance": max(0.0, old_bal - amount),
            "event_time": now_ms + event_offset_ms, "lat": loc[0], "lon": loc[1], "sent_at": now_ms}


def build_scenario(name: str):
    """Returns (records to send, check). check = dict describing the expected outcome."""
    run = uuid.uuid4().hex[:8]
    user = f"U-sc-{run}"  # a fresh user per run, so earlier history cannot affect the result
    now = int(time.time() * 1000)
    js = lambda p: json.dumps(p).encode()

    if name == "Normal payment":
        p = _payment(f"T-sc-{run}", user, now)
        return [(user, js(p))], {"kind": "decision", "id": p["transaction_id"],
                                 "verdict": "APPROVE", "codes": []}
    if name == "Impossible travel":
        a = _payment(f"T-sc-{run}-1", user, now, loc=MUMBAI)
        b = _payment(f"T-sc-{run}-2", user, now, loc=DELHI, event_offset_ms=10 * 60 * 1000)
        return [(user, js(a)), (user, js(b))], {"kind": "decision", "id": b["transaction_id"],
                                               "verdict": "REVIEW", "codes": ["IMPOSSIBLE_TRAVEL"]}
    if name == "Account drain (decline)":
        p = _payment(f"T-sc-{run}", user, now, amount=95000, old_bal=100000,
                     category="crypto_exchange", trust=0.08)
        return [(user, js(p))], {"kind": "decision", "id": p["transaction_id"], "verdict": "DECLINE",
                                 "codes": ["UNTRUSTED_DEVICE", "ACCOUNT_DRAIN", "HIGH_RISK_MERCHANT"]}
    if name == "Velocity burst":
        ps = [_payment(f"T-sc-{run}-{i}", user, now, event_offset_ms=i * 5000) for i in range(6)]
        return [(user, js(p)) for p in ps], {"kind": "decision", "id": ps[-1]["transaction_id"],
                                             "verdict": "REVIEW", "codes": ["HIGH_VELOCITY"]}
    if name == "Duplicate retry (x3)":
        p = _payment(f"T-sc-{run}", user, now)
        return [(user, js(p))] * 3, {"kind": "count", "id": p["transaction_id"], "rows": 1}
    if name == "Bad record":
        marker = f"{{bad-{run}"
        return [(user, marker.encode())], {"kind": "dead_letter", "marker": marker,
                                          "reason": "MALFORMED_JSON"}
    raise ValueError(name)


SCENARIOS = {
    "Normal payment": "→ APPROVE, no reasons",
    "Impossible travel": "Mumbai, then Delhi 10 min later → REVIEW (IMPOSSIBLE_TRAVEL)",
    "Account drain (decline)": "95% of balance, crypto, bad device → DECLINE",
    "Velocity burst": "6 payments in 25 s → 6th is REVIEW (HIGH_VELOCITY)",
    "Duplicate retry (x3)": "same payment sent 3 times → exactly 1 row",
    "Bad record": "broken JSON → dead letter MALFORMED_JSON",
}


def check_scenario(chk: dict):
    """Returns (status, actual-description). status: PASS, FAIL or WAITING."""
    if chk["kind"] == "decision":
        r = query("SELECT decision, reason_codes FROM decisions WHERE transaction_id = :i", i=chk["id"])
        if r.empty:
            return "WAITING", "not stored yet"
        verdict, codes = r.iloc[0].decision, list(r.iloc[0].reason_codes)
        ok = verdict == chk["verdict"] and codes == chk["codes"]
        return ("PASS" if ok else "FAIL"), f"{pill(verdict)} {', '.join(codes) or 'no reasons'}"
    if chk["kind"] == "count":
        n = int(query("SELECT count(*) AS n FROM decisions WHERE transaction_id = :i", i=chk["id"]).n[0])
        if n == 0:
            return "WAITING", "0 rows yet"
        return ("PASS" if n == chk["rows"] else "FAIL"), f"{n} row(s) stored"
    r = query("SELECT reason FROM dead_letters WHERE payload LIKE :m", m=chk["marker"] + "%")
    if r.empty:
        return "WAITING", "no dead letter yet"
    reason = r.reason[0]
    return ("PASS" if reason == chk["reason"] else "FAIL"), f"dead letter: {reason}"


# ---------------- Sidebar ----------------
st.sidebar.title("🛡️ SOMSAT")
auto = st.sidebar.toggle("Auto-refresh", value=os.getenv("DASH_AUTOREFRESH", "1") == "1")
every = st.sidebar.slider("Refresh every (s)", 1, 10, 3)
window_min = st.sidebar.slider("Latency window (minutes of stored rows)", 1, 120, 15)

st.sidebar.markdown("---")
st.sidebar.subheader("🧪 Test scenarios")
st.sidebar.caption("Each button sends real events through Kafka. Results appear on the main page.")
for name, expected in SCENARIOS.items():
    if st.sidebar.button(name, width="stretch", help=expected):
        try:
            records, chk = build_scenario(name)
            for k, v in records:
                send_raw(k, v)
            st.session_state.setdefault("runs", []).insert(
                0, {"name": name, "expected": expected, "check": chk, "sent": time.time()})
        except Exception as e:
            st.sidebar.error(f"Kafka error: {e}")
if st.sidebar.button("Run all scenarios", type="primary", width="stretch"):
    for name, expected in SCENARIOS.items():
        records, chk = build_scenario(name)
        for k, v in records:
            send_raw(k, v)
        st.session_state.setdefault("runs", []).insert(
            0, {"name": name, "expected": expected, "check": chk, "sent": time.time()})

with st.sidebar.expander("Send a custom payment"):
    with st.form("inject"):
        user = st.text_input("user_id", "U-demo")
        amount = st.number_input("amount", 1.0, 500000.0, 95000.0, 500.0)
        old_bal = st.number_input("old_balance", 0.0, 1e7, 100000.0, 1000.0)
        category = st.selectbox("merchant_category", ["crypto_exchange", "luxury_retail", "electronics",
                                                      "gaming_gambling", "grocery", "restaurant"])
        trust = st.slider("device_trust_score", 0.0, 1.0, 0.08, 0.01)
        city = st.selectbox("location", ["Mumbai", "Delhi"])
        if st.form_submit_button("Send"):
            p = _payment(f"T-ui-{uuid.uuid4().hex[:10]}", user, int(time.time() * 1000), amount,
                         old_bal, category, trust, MUMBAI if city == "Mumbai" else DELHI)
            try:
                send_raw(user, json.dumps(p).encode())
                st.success(f"Sent {p['transaction_id']}")
            except Exception as e:
                st.error(f"Kafka error: {e}")

# ---------------- Header + KPIs ----------------
st.title("Payment decisions")
st.caption("Kafka Streams (Scala) → payments.decisions → sink → PostgreSQL. Synthetic data, local run.")

k = query("""
  SELECT count(*) AS stored,
         count(*) FILTER (WHERE decision = 'APPROVE') AS approved,
         count(*) FILTER (WHERE decision = 'REVIEW')  AS review,
         count(*) FILTER (WHERE decision = 'DECLINE') AS declined,
         count(*) - count(DISTINCT transaction_id)     AS dup_rows,
         (SELECT count(*) FROM dead_letters)           AS dead_letters
  FROM decisions""").iloc[0]

c1, c2, c3, c4, c5, c6 = st.columns(6)
card(c1, "Stored", f"{int(k.stored):,}", "rows in decisions")
card(c2, "Approved", f"{int(k.approved):,}", "score < 30", VERDICT_COLORS["APPROVE"])
card(c3, "Review", f"{int(k.review):,}", "score 30–59", VERDICT_COLORS["REVIEW"])
card(c4, "Declined", f"{int(k.declined):,}", "score ≥ 60", VERDICT_COLORS["DECLINE"])
card(c5, "Duplicate rows", f"{int(k.dup_rows)}", "rows − distinct IDs")
card(c6, "Dead letters", f"{int(k.dead_letters):,}", "rejected input", "#A78BFA")

# ---------------- Scenario results ----------------
runs = st.session_state.get("runs", [])
if runs:
    st.markdown("##### 🧪 Scenario results")
    rows = []
    for r in runs[:12]:
        status, actual = check_scenario(r["check"])
        if status == "WAITING" and time.time() - r["sent"] > 20:
            status = "FAIL"  # nothing arrived in 20 s: is the Streams app or the sink running?
        icon = {"PASS": "✅ PASS", "FAIL": "❌ FAIL", "WAITING": "⏳ WAITING"}[status]
        rows.append(f"<tr><td>{icon}</td><td><b>{r['name']}</b></td><td>{r['expected']}</td>"
                    f"<td>{actual}</td></tr>")
    st.markdown("<table style='width:100%'><tr><th>Status</th><th>Scenario</th><th>Expected</th>"
                "<th>Actual (from PostgreSQL)</th></tr>" + "".join(rows) + "</table>",
                unsafe_allow_html=True)
    if st.button("Clear results"):
        st.session_state["runs"] = []
        st.rerun()

# ---------------- Charts ----------------
left, right = st.columns(2)
with left:
    st.markdown("##### Verdicts")
    v = query("SELECT decision, count(*) AS n FROM decisions GROUP BY decision")
    if not v.empty:
        fig = px.pie(v, values="n", names="decision", hole=0.45,
                     color="decision", color_discrete_map=VERDICT_COLORS)
        fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10))
        st.plotly_chart(fig, width="stretch")
with right:
    st.markdown("##### Reason codes")
    r = query("""SELECT code, count(*) AS n FROM decisions, unnest(reason_codes) AS code
                 GROUP BY code ORDER BY n DESC""")
    if not r.empty:
        fig = px.bar(r, x="n", y="code", orientation="h")
        fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10))
        st.plotly_chart(fig, width="stretch")

left, right = st.columns(2)
with left:
    st.markdown("##### Latency of recently stored rows")
    lat = query("""
      SELECT percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP
               (ORDER BY extract(epoch FROM decided_at - sent_at) * 1000) AS decided,
             percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP
               (ORDER BY extract(epoch FROM stored_at - sent_at) * 1000)  AS stored,
             count(*) AS n
      FROM decisions WHERE stored_at > now() - make_interval(mins => :m)""", m=window_min).iloc[0]
    if lat.n:
        st.dataframe(pd.DataFrame({"sent → decided (ms)": lat.decided, "sent → stored (ms)": lat.stored},
                                  index=["p50", "p95", "p99"]).round(0), width="stretch")
        st.caption(f"{int(lat.n)} rows stored in the last {window_min} min. Includes any time spent "
                   "waiting in Kafka (backlog, DB outage, sink not running), so it is not pure processing time.")
    else:
        st.info(f"No rows stored in the last {window_min} min.")
with right:
    st.markdown("##### Dead letters by reason")
    st.dataframe(query("SELECT reason, count(*) AS n FROM dead_letters GROUP BY reason ORDER BY n DESC"),
                 width="stretch", hide_index=True)

st.markdown("##### Latest decisions")
latest = query("""
  SELECT transaction_id, user_id, amount, merchant_category, velocity_1h,
         round(distance_km::numeric, 1) AS distance_km, round(speed_kmh::numeric) AS speed_kmh,
         score, decision, array_to_string(reason_codes, ', ') AS reasons, stored_at
  FROM decisions ORDER BY stored_at DESC LIMIT 25""")
# Whole row tinted by verdict; the verdict cell itself in bold color.
styled = (latest.style
          .apply(lambda row: [f"background-color: {ROW_BG.get(row.decision, '')}"] * len(row), axis=1)
          .map(lambda v: f"color: {VERDICT_COLORS.get(v, '')}; font-weight: 700", subset=["decision"]))
st.dataframe(styled, width="stretch", hide_index=True)

if auto:
    time.sleep(every)
    st.rerun()
