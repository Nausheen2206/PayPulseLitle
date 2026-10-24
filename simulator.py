import argparse
import csv
import heapq
import itertools
import json
import math
import os
import random
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import numpy as np

from master_data import BANKS, CITIES
from settings import KAFKA_BOOTSTRAP_SERVERS

IST = timezone(timedelta(hours=5, minutes=30))
RAILS = ["UPI", "CARD", "NETBANKING"]
RAIL_WEIGHTS = [0.6, 0.25, 0.15]
RAIL_EXTRA_FAIL = {"UPI": 0.0, "CARD": 0.01, "NETBANKING": 0.03}
HOURLY = [0.2, 0.1, 0.1, 0.1, 0.2, 0.4, 0.7, 1.0, 1.3, 1.5, 1.7, 1.9,
          2.0, 1.8, 1.6, 1.5, 1.5, 1.7, 2.0, 2.2, 2.0, 1.5, 0.9, 0.4]
HOURLY = [h / (sum(HOURLY) / 24) for h in HOURLY]   # average = 1.0
SETTLE_DELAY = (5, 60)        # seconds (time-compressed for demos)
LATE_RATE, LATE_DELAY = 0.02, (30, 120)
DIRTY_RATE, DUP_RATE = 0.02, 0.01
TXN_COUNTER = itertools.count(int(time.time()) % 1000000 * 1000)


def iso(ts):
    return ts.isoformat(timespec="milliseconds")


def load_master():
    with open("data/master/customers.csv") as f:
        customers = list(csv.DictReader(f))
    with open("data/master/merchants.csv") as f:
        merchants = list(csv.DictReader(f))
    with open("data/master/banks.json") as f:
        base_fail = {b["bank"]: b["base_fail_rate"] for b in json.load(f)}
    return customers, merchants, base_fail


def corrupt(p, R):
    kind = R.choice(["null_amount", "neg_amount", "bad_currency",
                     "bad_status", "null_customer", "bad_time"])
    if kind == "null_amount":
        p["amount"] = None
    elif kind == "neg_amount":
        p["amount"] = -abs(p["amount"])
    elif kind == "bad_currency":
        p["currency"] = "XXX"
    elif kind == "bad_status":
        p["status"] = "UNKNOWN"
    elif kind == "null_customer":
        p["customer_id"] = None
    else:
        p["event_time"] = "not-a-time"


def make_transaction(ts, ctx):
    """Returns (events, label). events = list of (topic, key, payload_str, arrival_offset_sec)."""
    R = ctx["R"]
    cust = R.choice(ctx["customers"])
    mer = R.choice(ctx["merchants"])
    cid = cust["customer_id"]
    bank = cust["primary_bank"] if R.random() < 0.9 else R.choice(BANKS)
    rail = R.choices(RAILS, RAIL_WEIGHTS)[0]
    amount = round(min(max(R.lognormvariate(math.log(float(cust["avg_amount"])), 0.8), 10), 200000), 2)
    new_dev = R.random() < 0.05
    dev_id = f"D{R.randint(10000, 99999)}" if new_dev else f"D{cid[1:]}"
    os_name = R.choice(["Android", "iOS"])
    city = cust["home_city"] if R.random() > 0.03 else R.choice(list(CITIES))
    lat, lon = CITIES[city]
    txn_id = f"TXN{ts:%Y%m%d}{next(TXN_COUNTER):06d}"

    def eid():
        return f"evt_{R.getrandbits(40):010x}"

    # outcome (depends only on initiation-time facts + bank health, so ML can learn it)
    degraded = ctx["degraded"](bank, ts)
    p_fail = (ctx["base_fail"][bank] + RAIL_EXTRA_FAIL[rail]
              + (0.04 if amount > 50000 else 0) + (0.03 if new_dev else 0))
    if degraded:
        p_fail = 0.25
    failed = R.random() < p_fail
    resp_ms = int(R.lognormvariate(math.log(600), 0.4) * (3 if degraded else 1))
    if failed:
        error = R.choice(["TIMEOUT", "BANK_DOWN"] if degraded
                         else ["INSUFFICIENT_FUNDS", "LIMIT_EXCEEDED", "TIMEOUT"])
    else:
        error = None
    t_resp = ts + timedelta(milliseconds=resp_ms)
    out = []

    # 1. payment event (business app, structured JSON with nested fields)
    payment = {
        "event_id": eid(), "event_type": "PAYMENT_INITIATED", "transaction_id": txn_id,
        "customer_id": cid, "merchant_id": mer["merchant_id"], "event_time": iso(ts),
        "amount": amount, "currency": "INR", "payment_method": rail, "bank": bank,
        "status": "INITIATED",
        "device": {"device_id": dev_id, "os": os_name, "is_new": new_dev},
        "location": {"city": city, "lat": lat, "lon": lon},
    }
    if R.random() < DIRTY_RATE:
        corrupt(payment, R)
    out.append(("payments", cid or "NA", json.dumps(payment), 0.0))

    # 2. bank response
    bank_ev = {
        "event_id": eid(), "transaction_id": txn_id, "bank": bank, "payment_method": rail,
        "event_time": iso(t_resp), "response_code": "91" if failed else "00",
        "bank_status": "DEBIT_FAILED" if failed else "DEBIT_SUCCESS",
        "response_time_ms": resp_ms, "error_code": error,
    }
    out.append(("bank_responses", txn_id, json.dumps(bank_ev), resp_ms / 1000))

    # 3. settlement (missing for the MISSING_SETTLEMENT scenario)
    label = "BANK_DEGRADATION" if degraded else "NORMAL"
    if not failed:
        if R.random() < ctx["missing_rate"]:
            label = "MISSING_SETTLEMENT"
        else:
            delay = R.uniform(*SETTLE_DELAY)
            settle = {
                "event_id": eid(), "transaction_id": txn_id, "merchant_id": mer["merchant_id"],
                "event_time": iso(t_resp + timedelta(seconds=delay)),
                "settlement_status": "SETTLED", "settled_amount": amount,
                "settlement_type": "CREDIT",
            }
            out.append(("settlements", txn_id, json.dumps(settle), resp_ms / 1000 + delay))

    # 4. device telemetry (IoT-style, unstructured log line)
    if R.random() < 0.3:
        line = (f"{iso(ts - timedelta(seconds=3))} INFO device dev={dev_id} os={os_name} "
                f"net={R.choice(['4G', '5G', 'WIFI'])} battery={R.randint(5, 100)} "
                f"lat={lat} lon={lon} cust={cid}")
        out.append(("device_telemetry", cid, line, 0.0))

    # 5. clickstream (variable schema)
    sess = f"S{R.getrandbits(32):08x}"
    out.append(("clickstream", cid, json.dumps(
        {"ts": iso(ts - timedelta(seconds=20)), "session_id": sess,
         "customer_id": cid, "event": "page_view", "page": "checkout"}), 0.0))
    out.append(("clickstream", cid, json.dumps(
        {"ts": iso(ts - timedelta(seconds=8)), "session_id": sess,
         "customer_id": cid, "event": "select_rail", "rail": rail, "amount_shown": amount}), 0.0))
    if failed and R.random() < 0.5:
        out.append(("clickstream", cid, json.dumps(
            {"ts": iso(t_resp + timedelta(seconds=3)), "session_id": sess,
             "customer_id": cid, "event": "retry", "retry_count": 1, "error_hint": error}),
            resp_ms / 1000 + 3))

    # late arrivals and duplicates
    final = []
    for topic, key, payload, off in out:
        if R.random() < LATE_RATE:
            off += R.uniform(*LATE_DELAY)
        final.append((topic, key, payload, off))
        if R.random() < DUP_RATE:
            final.append((topic, key, payload, off + R.uniform(0, 2)))
    return final, {"transaction_id": txn_id, "bank": bank, "label": label, "failed": failed}


def read_control():
    try:
        with open("control.json") as f:
            return json.load(f)
    except Exception:
        return {}


def run_live(args):
    from kafka import KafkaProducer

    customers, merchants, base_fail = load_master()
    seed = args.seed if args.seed is not None else int(time.time())
    R = random.Random(seed)
    nprng = np.random.default_rng(seed)
    prod = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks=1,
        linger_ms=20,
    )
    if not os.path.exists("control.json"):
        with open("control.json", "w") as f:
            json.dump({"degrade_bank": None, "missing_settlement_rate": 0.02}, f)

    if args.start == "now":
        sim_start = datetime.now(IST)
    else:
        sim_start = datetime.fromisoformat(args.start).replace(tzinfo=IST)
    wall_start = time.time()
    sim_prev = sim_start
    deg = {"bank": None, "until": None}
    next_deg = sim_start + timedelta(minutes=args.auto_every)

    ctx = {"R": R, "customers": customers, "merchants": merchants, "base_fail": base_fail}
    heap, seq, sent = [], itertools.count(), Counter()
    os.makedirs("data", exist_ok=True)
    labels_f = open("data/live_labels.jsonl", "a")
    last_print = time.time()
    print(f"Live: {args.rate} txn/s, speed x{args.speed}, sim clock starts "
          f"{sim_start:%Y-%m-%d %H:%M}. Ctrl+C to stop.")
    try:
        while True:
            tick = time.time()
            sim_now = sim_start + timedelta(seconds=(tick - wall_start) * args.speed)
            ctl = read_control()

            if args.auto:
                if deg["until"] and sim_now >= deg["until"]:
                    deg["bank"], deg["until"] = None, None
                if sim_now >= next_deg:
                    deg["bank"] = R.choice(BANKS)
                    deg["until"] = sim_now + timedelta(minutes=20)
                    next_deg = sim_now + timedelta(minutes=args.auto_every)
                    print(f"[scenario] {deg['bank']} degraded until {deg['until']:%H:%M}")

            forced = ctl.get("degrade_bank") or deg["bank"]
            ctx["degraded"] = lambda b, t, d=forced: d == b
            ctx["missing_rate"] = ctl.get("missing_settlement_rate", 0.02)

            span = max((sim_now - sim_prev).total_seconds(), 0.001)
            curve = 1.0 if args.flat else HOURLY[sim_now.hour] * (1.2 if sim_now.weekday() >= 5 else 1.0)
            for _ in range(nprng.poisson(args.rate * curve)):
                ts = sim_prev + timedelta(seconds=R.uniform(0, span))
                events, label = make_transaction(ts, ctx)
                labels_f.write(json.dumps(label) + "\n")
                for topic, key, payload, off in events:
                    heapq.heappush(heap, (tick + off / args.speed, next(seq), topic, key, payload))
            sim_prev = sim_now

            while heap and heap[0][0] <= time.time():
                _, _, topic, key, payload = heapq.heappop(heap)
                prod.send(topic, key=key.encode(), value=payload.encode())
                sent[topic] += 1
            labels_f.flush()

            if time.time() - last_print >= 10:
                print(f"sim {sim_now:%m-%d %H:%M} | sent:", dict(sent))
                last_print = time.time()
            time.sleep(max(0, 1.0 - (time.time() - tick)))
    except KeyboardInterrupt:
        prod.flush()
        print("Stopped. Total sent:", dict(sent))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=5.0, help="transactions per real second")
    ap.add_argument("--speed", type=float, default=1.0, help="simulated seconds per real second (1 = real time)")
    ap.add_argument("--start", default="now", help="'now', or a past time like 2026-10-18T06:00:00 when speed > 1")
    ap.add_argument("--flat", action="store_true", help="disable the hourly traffic curve")
    ap.add_argument("--auto", action="store_true", help="random 20-min bank degradations")
    ap.add_argument("--auto-every", type=int, default=120, help="simulated minutes between auto degradations")
    ap.add_argument("--seed", type=int, default=None)
    run_live(ap.parse_args())