from flask import Flask, jsonify, render_template_string
import websocket
import json
import threading
import time
from datetime import datetime, timezone
app = Flask(__name__)

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
SYMBOL = "1HZ100V"
signal_history = []
signal_lock = threading.Lock()
EVALUATION_TICKS = 10
@app.route("/")
def home():
    return jsonify({
        "status": "online",
        "bot": "Deriv Trading Bot",
        "mode": "demo_only",
        "trading_enabled": False,
        "message": "Bot is running. No trades are being placed."
    })


@app.route("/health")
def health():
    return jsonify({"status": "healthy"})


@app.route("/markets")
def markets():
    connection = None

    try:
        connection = websocket.create_connection(
            DERIV_URL,
            timeout=10
        )

        connection.send(json.dumps({
            "active_symbols": "brief"
        }))

        response = json.loads(connection.recv())

        if "error" in response:
            return jsonify({
                "status": "error",
                "message": response["error"].get("message")
            }), 502

        return jsonify({
            "status": "connected",
            "markets": response.get("active_symbols", [])
        })

    except Exception as error:
        return jsonify({
            "status": "error",
            "message": str(error)
        }), 502

    finally:
        if connection is not None:
            connection.close()


@app.route("/price")
def price():
    connection = None

    try:
        connection = websocket.create_connection(
            DERIV_URL,
            timeout=10
        )

        connection.send(json.dumps({
            "ticks": SYMBOL,
        }))

        response = json.loads(connection.recv())

        if "error" in response:
            return jsonify({
                "status": "error",
                "message": response["error"].get("message")
            }), 502

        return jsonify({
            "status": "connected",
            "symbol": SYMBOL,
            "tick": response.get("tick")
        })

    except Exception as error:
        return jsonify({
            "status": "error",
            "message": str(error)
        }), 502

    finally:
        if connection is not None:
            connection.close()
@app.route("/signal", methods=["POST"])
def signal():
    if not signal_lock.acquire(blocking=False):
        return jsonify(status="error", message="A test is already running."), 409
    connection = None
    try:
        connection = websocket.create_connection(DERIV_URL, timeout=10)
        connection.send(json.dumps({"ticks_history": SYMBOL, "count": 20,
                                    "end": "latest", "style": "ticks"}))
        response = json.loads(connection.recv())
        if "error" in response:
            raise ValueError(response["error"].get("message"))
        prices = response.get("history", {}).get("prices", [])
        if len(prices) < 20:
            raise ValueError("Not enough price data")
        first_price, last_price = float(prices[0]), float(prices[-1])
        direction = "UP" if last_price > first_price else "DOWN" if last_price < first_price else "SIDEWAYS"
        decision_time = time.time()
        record = dict(timestamp=datetime.now(timezone.utc).isoformat(), symbol=SYMBOL,
                      direction=direction, first_price=first_price, latest_price=last_price,
                      entry_price=None, expiry_price=None, result="SKIPPED" if direction == "SIDEWAYS" else "PENDING")
        if direction != "SIDEWAYS":
            # Freeze direction before receiving any evaluation ticks.
            connection.send(json.dumps({"ticks": SYMBOL, "subscribe": 1}))
            deadline = time.monotonic() + 25
            previous_epoch = decision_time
            future = []
            while len(future) < EVALUATION_TICKS + 1:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Future tick test timed out; no result recorded.")
                connection.settimeout(min(5, remaining))
                msg = json.loads(connection.recv())
                if "error" in msg:
                    raise ValueError(msg["error"].get("message"))
                tick = msg.get("tick")
                if not tick:
                    continue
                epoch = float(tick["epoch"])
                if epoch <= previous_epoch:
                    continue
                previous_epoch = epoch
                future.append(float(tick["quote"]))
            entry, expiry = future[0], future[-1]
            record.update(entry_price=entry, expiry_price=expiry,
                          result="TIE" if entry == expiry else "WIN" if (expiry > entry) == (direction == "UP") else "LOSS")
        signal_history.append(record)
        if len(signal_history) > 100:
            signal_history.pop(0)
        return jsonify(status="connected", trading_enabled=False, **record)
    except Exception as error:
        return jsonify(status="error", message=str(error)), 502
    finally:
        try:
            if connection is not None:
                connection.close()
        finally:
            signal_lock.release()

@app.route("/history")
def history():
    return jsonify({
        "status": "success",
        "total_signals": len(signal_history),
        "trading_enabled": False,
        "signals": signal_history
    })
@app.route("/dashboard")
def dashboard():
    return render_template_string("""
<!DOCTYPE html>
<html>
<head>
    <title>Deriv Trading Bot</title>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        body {
            background: #0f172a;
            color: white;
            font-family: Arial, sans-serif;
            padding: 20px;
        }
        h1 { color: #38bdf8; }
        .panel {
            background: #1e293b;
            padding: 20px;
            border-radius: 12px;
            margin-bottom: 20px;
        }
        .UP { color: #22c55e; }
        .DOWN { color: #ef4444; }
        .SIDEWAYS { color: #facc15; }
        button {
            background: #15803d;
            color: white;
            padding: 14px 20px;
            border: none;
            border-radius: 8px;
            cursor: pointer;
        }
        table {
            width: 100%;
            border-collapse: collapse;
        }
        th, td {
            padding: 12px;
            border-bottom: 1px solid #334155;
            text-align: left;
        }
        .table-wrap { overflow-x: auto; }
    </style>
</head>
<body>

<h1>Deriv Trading Bot</h1>
<p>Volatility 100 (1s) Index</p>

<div class="panel">
    <p>Dashboard: Online</p>
    <p>Mode: Signal testing only</p>
    <p>Automatic Trading: DISABLED</p>
    <h2>Total Signals: {{ signals|length }}</h2>
    {% set wins = signals|selectattr('result', 'equalto', 'WIN')|list|length %}
    {% set losses = signals|selectattr('result', 'equalto', 'LOSS')|list|length %}
    <p>Wins: {{ wins }} | Losses: {{ losses }} | Ties: {{ signals|selectattr('result', 'equalto', 'TIE')|list|length }} | Skipped: {{ signals|selectattr('result', 'equalto', 'SKIPPED')|list|length }}</p>
    <p>Directional accuracy: {{ ('%.1f'|format(100*wins/(wins+losses)) ~ '%') if wins+losses else 'Not tested yet' }}</p>
    <p>10 future ticks after entry. Ties and skipped signals excluded from accuracy. No trades or payout simulation. Last 100 completed tests; history resets on restart.</p>

    {% if signals %}
    <h2 class="{{ signals[-1].direction }}">
        {{ signals[-1].direction }}
    </h2>
    <h2>Latest Price: {{ signals[-1].latest_price }}</h2>
    {% else %}
    <p>No signals recorded yet.</p>
    {% endif %}

    <button onclick="generateSignal(this)">
        Generate Signal
    </button>
    <button id="auto" onclick="toggleAuto()">Start automatic testing</button>
    <p id="message"></p>
</div>

<div class="panel">
    <h2>Signal History</h2>
    <div class="table-wrap">
    <table>
        <tr>
            <th>Time (UTC)</th>
            <th>Direction</th>
            <th>First Price</th>
            <th>Latest Price</th><th>Entry Price</th><th>Expiry Price</th><th>Result</th>
        </tr>
        {% for s in signals|reverse %}
        <tr>
            <td>{{ s.timestamp }}</td>
            <td class="{{ s.direction }}">{{ s.direction }}</td>
            <td>{{ s.first_price }}</td>
            <td>{{ s.latest_price }}</td><td>{{ s.entry_price if s.entry_price is not none else "—" }}</td><td>{{ s.expiry_price if s.expiry_price is not none else "—" }}</td><td>{{ s.result }}</td>
        </tr>
        {% endfor %}
    </table>
    </div>
</div>

<script>
let autoTimer;
function toggleAuto() {
    if (sessionStorage.getItem("autoTest") === "yes") {
        sessionStorage.removeItem("autoTest");
        clearTimeout(autoTimer);
        document.getElementById("auto").textContent = "Start automatic testing";
    } else {
        sessionStorage.setItem("autoTest", "yes");
        scheduleAuto();
    }
}
function scheduleAuto() {
    document.getElementById("auto").textContent = "Stop automatic testing";
    autoTimer = setTimeout(() => {
        const button = document.querySelector('button[onclick="generateSignal(this)"]');
        if (!button.disabled && sessionStorage.getItem("autoTest") === "yes") generateSignal(button);
    }, 3000);
}
if (sessionStorage.getItem("autoTest") === "yes") scheduleAuto();
async function generateSignal(button) {
    button.disabled = true;
    document.getElementById("message").textContent =
        "Testing next 10 ticks...";
    try {
        const response = await fetch("/signal", {method: "POST", cache: "no-store"});
        const data = await response.json();
        if (!response.ok || data.status !== "connected") {
            throw new Error(data.message || "Signal failed");
        }
        window.location.reload();
    } catch (error) {
        document.getElementById("message").textContent =
            error.message;
        button.disabled = false;
    }
}
</script>

</body>
</html>
""".replace("\u00a0", " "), signals=list(signal_history))
