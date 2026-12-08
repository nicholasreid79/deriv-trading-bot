from flask import Flask, jsonify, render_template_string, request
import websocket
import json
import threading
import time
import os
import hmac
import uuid
import psycopg2
from psycopg2.extras import Json
from contextlib import closing, contextmanager
from datetime import datetime, timezone

app = Flask(__name__)

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
SYMBOL = "1HZ100V"
EVALUATION_TICKS = 10
STRATEGY = "v2_consensus"
HISTORY_TICKS = 120
HORIZONS = (5, 10, 30, 60)
job_lock = threading.Lock()
job = {}


@app.before_request
def protect_dashboard():
    # Optional HTTP Basic protection; configure both variables on the host.
    if request.endpoint in {"dashboard", "signal", "signal_status", "history", "database_health"}:
        password = os.environ.get("BOT_PASSWORD")
        if password:
            auth = request.authorization
            if not auth or not hmac.compare_digest((auth.username or "").encode(), os.environ.get("BOT_USERNAME", "admin").encode()) or not hmac.compare_digest((auth.password or "").encode(), password.encode()):
                return "Authentication required", 401, {"WWW-Authenticate": 'Basic realm="Bot dashboard"'}
        if request.endpoint == "signal" and request.headers.get("X-Bot-Request") != "1":
            return jsonify(status="error", message="Missing signal request header."), 403



# DATABASE CONNECTION

@contextmanager
def database():
    with closing(psycopg2.connect(
        os.environ["DATABASE_URL"],
        connect_timeout=10,
    )) as conn:
        with conn:
            yield conn



def create_table(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS signal_history (
            id BIGSERIAL PRIMARY KEY,
            record JSONB NOT NULL
        )
    """)


def save_signal(record):
    with database() as conn:
        with conn.cursor() as cursor:
            create_table(cursor)
            cursor.execute(
                "INSERT INTO signal_history (record) VALUES (%s)",
                (Json(record),)
            )


def load_history():
    with database() as conn:
        with conn.cursor() as cursor:
            create_table(cursor)

            cursor.execute("""
                SELECT record
                FROM signal_history
                ORDER BY id DESC
                LIMIT 100
            """)

            signals = [row[0] for row in cursor.fetchall()]
            signals.reverse()

            cursor.execute("""
                SELECT record->>'result', COUNT(*)
                FROM signal_history
                GROUP BY record->>'result'
            """)

            counts = dict(cursor.fetchall())

            cursor.execute("""
                SELECT record->>'result', COUNT(*) FROM signal_history
                WHERE record->>'strategy' = %s GROUP BY record->>'result'
            """, (STRATEGY,))
            v2 = dict(cursor.fetchall())
            cursor.execute("""
                SELECT h.key, h.value, COUNT(*) FROM signal_history
                CROSS JOIN LATERAL jsonb_each_text(COALESCE(record->'horizon_results', '{}'::jsonb)) h
                WHERE record->>'strategy' = %s GROUP BY h.key, h.value
            """, (STRATEGY,))
            horizon_counts = {str(h): {} for h in HORIZONS}
            for h, result, count in cursor.fetchall():
                horizon_counts.setdefault(h, {})[result] = count

    legacy = {k: n-v2.get(k,0) for k,n in counts.items()}
    def summarize(c):
        w,l = c.get("WIN",0),c.get("LOSS",0)
        return {"total":sum(c.values()), "wins":w, "losses":l,
                "ties":c.get("TIE",0), "skipped":c.get("SKIPPED",0),
                "accuracy":round(100*w/(w+l),1) if w+l else None}
    counts = v2
    wins = counts.get("WIN", 0)
    losses = counts.get("LOSS", 0)
    ties = counts.get("TIE", 0)
    skipped = counts.get("SKIPPED", 0)

    stats = {
        "total": sum(counts.values()),
        "wins": wins,
        "losses": losses,
        "ties": ties,
        "skipped": skipped,
        "accuracy": round(
            100 * wins / (wins + losses), 1
        ) if wins + losses else None
    }

    stats["legacy"] = summarize(legacy)
    stats["horizons"] = {h:summarize(c) for h,c in horizon_counts.items()}
    return signals, stats


# BOT STATUS

@app.route("/")
def home():
    return jsonify({
        "status": "online",
        "bot": "Deriv Trading Bot",
        "mode": "demo_only",
        "trading_enabled": False,
        "message": "Signal testing only. No trades are being placed."
    })


@app.route("/health")
def health():
    return jsonify({"status": "healthy"})


@app.route("/database-health")
def database_health():
    try:
        with database() as conn:
            with conn.cursor() as cursor:
                create_table(cursor)
                cursor.execute("SELECT 1")
                cursor.fetchone()

        return jsonify({
            "database": "connected",
            "storage": "ready",
            "trading_enabled": False
        })

    except Exception:
        app.logger.exception("Bot operation failed")
        return jsonify({
            "database": "connection_failed",
            "trading_enabled": False
        }), 503


# MARKET INFORMATION

@app.route("/markets")
def markets():
    try:
        with closing(websocket.create_connection(
            DERIV_URL, timeout=10
        )) as connection:

            connection.send(json.dumps({
                "active_symbols": "brief"
            }))

            response = json.loads(connection.recv())

            if "error" in response:
                raise ValueError("Market request failed")

            return jsonify({
                "status": "connected",
                "markets": response.get("active_symbols", [])
            })

    except Exception:
        app.logger.exception("Bot operation failed")
        return jsonify({
            "status": "error",
            "message": "Unable to retrieve markets."
        }), 502


@app.route("/price")
def price():
    try:
        with closing(websocket.create_connection(
            DERIV_URL, timeout=10
        )) as connection:

            connection.send(json.dumps({
                "ticks": SYMBOL
            }))

            response = json.loads(connection.recv())

            if "error" in response:
                raise ValueError("Price request failed")

            return jsonify({
                "status": "connected",
                "symbol": SYMBOL,
                "tick": response.get("tick")
            })

    except Exception:
        app.logger.exception("Bot operation failed")
        return jsonify({
            "status": "error",
            "message": "Unable to retrieve price."
        }), 502


# Experimental indicators; scores are agreement counts, not probabilities.
def ema_series(values, period):
    alpha = 2 / (period + 1)
    out = [values[0]]
    for value in values[1:]:
        out.append(alpha * value + (1 - alpha) * out[-1])
    return out


def analyze_prices(prices):
    fast = ema_series(prices, 9)[-1]
    slow = ema_series(prices, 21)[-1]
    changes = [b-a for a,b in zip(prices[-15:-1], prices[-14:])]
    gain = sum(max(x, 0) for x in changes)
    loss = sum(max(-x, 0) for x in changes)
    rsi = 100 * gain / (gain + loss) if gain + loss else 50
    macd = [a-b for a,b in zip(ema_series(prices,12), ema_series(prices,26))]
    histogram = macd[-1] - ema_series(macd,9)[-1]
    momentum = prices[-1] - prices[-6]
    votes = [fast-slow, rsi-50, histogram, momentum]
    up = sum(x > 0 for x in votes)
    down = sum(x < 0 for x in votes)
    direction = "UP" if up == 4 else "DOWN" if down == 4 else "SIDEWAYS"
    return direction, {"agreement": max(up,down), "ema9": fast, "ema21": slow,
                       "rsi14_simple": rsi, "macd_histogram": histogram, "momentum5": momentum}


def outcome(entry, expiry, direction):
    if entry == expiry:
        return "TIE"
    return "WIN" if (expiry > entry) == (direction == "UP") else "LOSS"


# SIGNAL TESTING

@app.route("/signal", methods=["POST"])
def signal():
    with job_lock:
        if job.get("status") == "running":
            return jsonify(status="running", job_id=job["job_id"]), 202
        job_id = uuid.uuid4().hex
        job.clear()
        job.update(job_id=job_id, status="running", progress=0)
        try:
            threading.Thread(target=run_job, daemon=True).start()
        except Exception:
            job.update(status="error", message="Could not start test.")
            return jsonify(**job), 503
    return jsonify(status="running", job_id=job_id), 202

@app.route("/signal-status/<job_id>")
def signal_status(job_id):
    with job_lock:
        if job.get("job_id") != job_id:
            return jsonify(status="error", message="Test unavailable; check history before retrying."), 404
        return jsonify(**job)

def run_job():
    app.logger.warning("V2.2 test started")
    try:
        with app.app_context():
            data = app.make_response(run_test()).get_json()
        with job_lock:
            job.update(data)
        app.logger.warning("V2.2 test finished: %s / %s", data.get("status"), data.get("result"))
    except Exception:
        app.logger.exception("Background test failed")
        with job_lock:
            job.update(status="error", message="Background test failed; check logs.")

def run_test():
    connection = None

    try:
        connection = websocket.create_connection(
            DERIV_URL,
            timeout=10
        )

        connection.send(json.dumps({
            "ticks_history": SYMBOL,
            "count": HISTORY_TICKS,
            "end": "latest",
            "style": "ticks"
        }))

        response = json.loads(connection.recv())

        if "error" in response:
            raise ValueError("Market history request failed")

        prices = response.get(
            "history", {}
        ).get("prices", [])

        if len(prices) < HISTORY_TICKS:
            raise ValueError("Not enough price data")

        prices = [float(p) for p in prices]
        first_price, last_price = prices[0], prices[-1]
        direction, indicators = analyze_prices(prices)
        decision_time = time.time()

        record = {
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "symbol": SYMBOL,
            "strategy": STRATEGY,
            "indicators": indicators,
            "horizon_results": {},
            "direction": direction,
            "first_price": first_price,
            "latest_price": last_price,
            "entry_price": None,
            "expiry_price": None,
            "result": "SKIPPED" if direction == "SIDEWAYS" else "PENDING"
        }

        if direction != "SIDEWAYS":

            connection.send(json.dumps({
                "ticks": SYMBOL,
                "subscribe": 1
            }))

            deadline = time.monotonic() + 100
            previous_epoch = decision_time
            future = []

            while len(future) < max(HORIZONS) + 1:

                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise TimeoutError(
                        "Future tick test timed out."
                    )

                connection.settimeout(
                    min(5, remaining)
                )

                try:
                    msg = json.loads(connection.recv())
                except websocket.WebSocketTimeoutException:
                    continue

                if "error" in msg:
                    raise ValueError("Tick request failed")

                tick = msg.get("tick")

                if not tick:
                    continue

                epoch = float(tick["epoch"])

                if epoch <= previous_epoch:
                    continue

                previous_epoch = epoch
                future.append(float(tick["quote"]))
                with job_lock:
                    job["progress"] = max(0, len(future) - 1)

            entry = future[0]
            expiry = future[EVALUATION_TICKS]
            record.update(
                entry_price=entry,
                expiry_price=expiry,
                result=outcome(entry, expiry, direction),
                horizon_results={str(h): outcome(entry, future[h], direction) for h in HORIZONS}
            )

        save_signal(record)

        return jsonify(
            status="connected",
            trading_enabled=False,
            **record
        )

    except (TimeoutError, websocket.WebSocketTimeoutException):
        app.logger.warning("Deriv tick request timed out")
        return jsonify(status="error", message="Deriv tick request timed out. No result saved."), 504

    except (psycopg2.Error, KeyError):
        app.logger.exception("Database or data error during signal test")
        return jsonify(
            status="error",
            message="Database or data error. Result not confirmed."
        ), 503

    except Exception:
        app.logger.exception("Bot operation failed")
        return jsonify(
            status="error",
            message="Signal test failed. Please try again."
        ), 502

    finally:
        try:
            if connection is not None:
                connection.close(timeout=1)
        except Exception:
            app.logger.warning("WebSocket close failed", exc_info=True)



# PERMANENT HISTORY

@app.route("/history")
def history():
    try:
        signals, stats = load_history()

        return jsonify({
            "status": "success",
            "total_signals": stats["total"],
            "trading_enabled": False,
            "statistics": stats,
            "signals": signals
        })

    except Exception:
        app.logger.exception("Bot operation failed")
        return jsonify({
            "status": "error",
            "message": "Database unavailable."
        }), 503


# DASHBOARD

@app.route("/dashboard")
def dashboard():

    try:
        signals, stats = load_history()
        db_status = "CONNECTED"
    except Exception:
        app.logger.exception("Bot operation failed")
        signals = []
        stats = {
            "total": 0,
            "wins": 0,
            "losses": 0,
            "ties": 0,
            "skipped": 0,
            "accuracy": None
        }
        db_status = "CONNECTION FAILED"

    return render_template_string("""
<!DOCTYPE html>
<html>
<head>
    <title>Deriv Trading Bot</title>
    <meta name="viewport"
          content="width=device-width, initial-scale=1">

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

        .UP, .WIN, .green {
            color: #22c55e;
        }

        .DOWN, .LOSS, .red {
            color: #ef4444;
        }

        .SIDEWAYS, .TIE, .SKIPPED {
            color: #facc15;
        }

        button {
            background: #15803d;
            color: white;
            padding: 14px 20px;
            border: none;
            border-radius: 8px;
            cursor: pointer;
            margin: 5px;
        }

        button:disabled {
            opacity: 0.5;
            cursor: not-allowed;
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

        .table-wrap {
            overflow-x: auto;
        }
    </style>
</head>

<body>

<h1>Deriv Trading Bot V2.1</h1>
<p>Volatility 100 (1s) Index</p>

<div class="panel">

    <p>Dashboard: Online</p>
    <p>Mode: Signal testing only</p>
    <p>Automatic Trading: DISABLED</p>

    <p>Database:
        <strong class="{{ 'green' if db_status == 'CONNECTED' else 'red' }}">
            {{ db_status }}
        </strong>
    </p>

    {% if db_status == 'CONNECTED' %}

    <h2>V2 Test Attempts: {{ stats.total }}</h2>

    <p>
        Wins: {{ stats.wins }} |
        Losses: {{ stats.losses }} |
        Ties: {{ stats.ties }} |
        Skipped: {{ stats.skipped }}
    </p>

    <h2>V2 Directional Accuracy (10 ticks):
        {% if stats.accuracy is not none %}
            {{ stats.accuracy }}%
        {% else %}
            Not tested yet
        {% endif %}
    </h2>

    <p>Original strategy: {{ stats.legacy.wins }} wins / {{ stats.legacy.losses }} losses; accuracy {{ stats.legacy.accuracy if stats.legacy.accuracy is not none else "—" }}%</p>
    <h3>V2 horizon comparison (same predictions)</h3>
    <table><tr><th>Ticks</th><th>Wins</th><th>Losses</th><th>Ties</th><th>Accuracy</th></tr>
    {% for h, v in stats.horizons.items() %}
    <tr><td>{{ h }}</td><td>{{ v.wins }}</td><td>{{ v.losses }}</td><td>{{ v.ties }}</td><td>{{ v.accuracy ~ '%' if v.accuracy is not none else '—' }}</td></tr>
    {% endfor %}</table>
    <p>Indicator agreement is not a calibrated probability. No accuracy improvement is assumed.</p>
    <p>
        Automatic testing requires this browser tab to remain open.
        Results saved in PostgreSQL.
        Accuracy excludes ties and skipped signals.
        No real trades or payout simulation.
    </p>

    {% if signals %}

    <h2 class="{{ signals[-1].direction }}">
        {{ signals[-1].direction }}
    </h2>

    <h2>Latest Price: {{ signals[-1].latest_price }}</h2>

    {% else %}

    <p>No signals recorded yet.</p>

    {% endif %}

    <button id="generate" onclick="generateSignal(this)">
        Generate Signal
    </button>

    <button id="auto" onclick="toggleAuto()">
        Start automatic testing
    </button>

    {% else %}

    <p class="red">
        Testing unavailable until database connection is restored.
    </p>

    {% endif %}

    <p id="message"></p>

</div>

<div class="panel">

    <h2>Signal History</h2>
    <p>Showing the latest 100 saved results.</p>

    <div class="table-wrap">
        <table>
            <tr>
                <th>Time (UTC)</th>
                <th>Strategy</th><th>Agreement</th><th>Direction</th>
                <th>First Price</th>
                <th>Latest Price</th>
                <th>Entry Price</th>
                <th>Expiry Price</th>
                <th>Result</th>
            </tr>

            {% for s in signals|reverse %}

            <tr>
                <td>{{ s.timestamp }}</td><td>{{ s.strategy|default("Original") }}</td><td>{{ s.indicators.agreement ~ "/4" if s.indicators is defined else "—" }}</td>

                <td class="{{ s.direction }}">
                    {{ s.direction }}
                </td>

                <td>{{ s.first_price }}</td>
                <td>{{ s.latest_price }}</td>

                <td>
                    {{ s.entry_price if s.entry_price is not none else "—" }}
                </td>

                <td>
                    {{ s.expiry_price if s.expiry_price is not none else "—" }}
                </td>

                <td class="{{ s.result }}">
                    {{ s.result }}
                </td>
            </tr>

            {% endfor %}

        </table>
    </div>

</div>

<script>

let autoTimer;
const autoButton = document.getElementById("auto");
const generateButton = document.getElementById("generate");
const autoKey = "autoTestNeon";

function stopAuto() {
    sessionStorage.removeItem(autoKey);
    clearTimeout(autoTimer);

    if (autoButton) {
        autoButton.textContent = "Start automatic testing";
    }
}

function toggleAuto() {
    if (sessionStorage.getItem(autoKey) === "yes") {
        stopAuto();
    } else {
        sessionStorage.setItem(autoKey, "yes");
        scheduleAuto();
    }
}

function scheduleAuto() {
    if (!autoButton || !generateButton) {
        stopAuto();
        return;
    }

    clearTimeout(autoTimer);

    autoButton.textContent = "Stop automatic testing";

    autoTimer = setTimeout(() => {
        if (sessionStorage.getItem(autoKey) === "yes") {
            if (!generateButton.disabled) {
                generateSignal(generateButton);
            } else {
                scheduleAuto();
            }
        }
    }, 60000);
}

async function readJson(response) {
    const content = response.headers.get("content-type") || "";
    if (!content.includes("application/json")) throw new Error("Server returned HTTP " + response.status + " instead of JSON. Check Render logs.");
    const data = await response.json();
    if (!response.ok) throw new Error(data.message || "HTTP " + response.status);
    return data;
}

async function pollStatus(jobId) {
    for (let attempt = 1; attempt <= 5; attempt++) {
        let response;
        try {
            response = await fetch("/signal-status/" + encodeURIComponent(jobId), {cache: "no-store"});
        } catch (error) {
            if (attempt === 5) throw new Error("Progress connection lost after 5 attempts. Refresh to check saved history before starting another test.");
            document.getElementById("message").textContent = "Reconnecting to test (" + attempt + "/5)...";
            await new Promise(resolve => setTimeout(resolve, 3000));
            continue;
        }
        if ([502, 503, 504].includes(response.status) && attempt < 5) {
            await new Promise(resolve => setTimeout(resolve, 3000));
            continue;
        }
        return await readJson(response);
    }
}

async function generateSignal(button) {

    button.disabled = true;

    document.getElementById("message").textContent =
        "Testing up to 60 ticks...";

    try {
        let response;
        try {
        response = await fetch("/signal", {
            method: "POST",
            headers: {"X-Bot-Request": "1"},
            cache: "no-store"
        });

        } catch (error) {
            throw new Error("Could not confirm test start. Refresh and check history before retrying. Render logs: POST /signal.");
        }
        let data = await readJson(response);
        if (data.status !== "running" || !data.job_id) throw new Error("Could not start test");
        const jobId = data.job_id;
        const deadline = Date.now() + 180000;
        while (data.status === "running") {
            if (Date.now() > deadline) throw new Error("Progress check expired; check history before retrying.");
            await new Promise(resolve => setTimeout(resolve, 2000));
            data = await pollStatus(jobId);
            document.getElementById("message").textContent = "Testing: " + (data.progress || 0) + " / 60 ticks";
        }
        if (data.status !== "connected") throw new Error(data.message || "Signal failed");

        window.location.reload();

    } catch (error) {
        stopAuto();

        document.getElementById("message").textContent =
            error.message;

        button.disabled = false;
    }
}

if (sessionStorage.getItem(autoKey) === "yes") {
    scheduleAuto();
}

</script>

</body>
</html>
""", signals=signals, stats=stats, db_status=db_status)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), debug=False)
