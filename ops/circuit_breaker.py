#!/usr/bin/env python3
# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""Account-level circuit breaker for automated Kalshi trading.

Reads the account balance via signed REST, tracks a session baseline, and
engages the halt file when drawdown exceeds MAX_LOSS_USD. Single-step balance
jumps larger than DEPOSIT_JUMP_USD are treated as deposits and raise the
baseline, so a mid-session top-up cannot mask trading losses. Never un-trips
itself. Run from a scheduler (systemd timer / cron) every 30-60s.

Your trading daemons must check HALT_PATH before every order batch and
cancel-all when it appears. A breaker no daemon honors is decoration.

Env: KALSHI_KEY_ID, KALSHI_KEY_PATH, HALT_PATH, STATE_PATH, MAX_LOSS_USD,
optional WEBHOOK_URL (Discord-compatible) for alerts.
"""
import base64
import json
import os
import time
import urllib.request

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

API = "https://api.elections.kalshi.com"
KEY_ID = os.environ["KALSHI_KEY_ID"]
KEY_PATH = os.environ.get("KALSHI_KEY_PATH", "config/keys/kalshi_key.pem")
HALT = os.environ.get("HALT_PATH", "config/HALT_TRADING")
STATE = os.environ.get("STATE_PATH", "data/breaker_state.json")
MAX_LOSS = float(os.environ.get("MAX_LOSS_USD", "100"))
DEPOSIT_JUMP = float(os.environ.get("DEPOSIT_JUMP_USD", "50"))

key = serialization.load_pem_private_key(open(KEY_PATH, "rb").read(), password=None)


def get(path):
    ts = str(int(time.time() * 1000))
    sig = key.sign((ts + "GET" + path.split("?")[0]).encode(),
                   padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                               salt_length=hashes.SHA256().digest_size),
                   hashes.SHA256())
    req = urllib.request.Request(API + path, headers={
        "KALSHI-ACCESS-KEY": KEY_ID,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        "KALSHI-ACCESS-TIMESTAMP": ts})
    return json.load(urllib.request.urlopen(req, timeout=10))


bal = sum(float(b["balance"]) for b in get("/trade-api/v2/portfolio/balance")["balance_breakdown"])

state = {"baseline": bal, "last_seen": bal, "tripped": False}
if os.path.exists(STATE):
    try:
        state = json.load(open(STATE))
    except Exception:
        pass

jump = bal - state.get("last_seen", bal)
if jump > DEPOSIT_JUMP:
    state["baseline"] += jump
state["last_seen"] = bal

drawdown = state["baseline"] - bal
if drawdown >= MAX_LOSS and not state.get("tripped"):
    state["tripped"] = True
    open(HALT, "a").close()
    msg = (f"CIRCUIT BREAKER TRIPPED: drawdown ${drawdown:.2f} from baseline "
           f"${state['baseline']:.2f} (balance ${bal:.2f}). Halt engaged.")
    print(msg)
    hook = os.environ.get("WEBHOOK_URL")
    if hook:
        try:
            req = urllib.request.Request(
                hook, data=json.dumps({"content": msg}).encode(),
                headers={"Content-Type": "application/json",
                         "User-Agent": "circuit-breaker/1.0"}, method="POST")
            urllib.request.urlopen(req, timeout=10)
        except Exception as e:
            print(f"webhook failed: {e}")
else:
    print(f"ok: balance {bal:.2f}, baseline {state['baseline']:.2f}, "
          f"drawdown {drawdown:.2f}, tripped={state.get('tripped')}")

json.dump(state, open(STATE, "w"))
