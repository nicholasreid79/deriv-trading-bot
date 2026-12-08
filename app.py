from flask import Flask, jsonify, render_template_string, request
import websocket
import json
import threading
import time
import os
import hmac
import psycopg2
from psycopg2.extras import Json
from contextlib import closing, contextmanager
from datetime import datetime, timezone

app = Flask(__name__)

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
SYMBOL = "1HZ100V"
EVALUATION_TICKS = 10
signal_lock = threading.Lock()


@app.before_request
def protect_dashboard():
    # Optional HTTP Basic protection; configure both variables on the host.
    if request.endpoint in {"dashboard", "signal", "history", "database_health"}:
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
        options="-c statement_timeout=10000 -c lock_timeout=5000"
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


# SIGNAL TESTING

@app.route("/signal", methods=["POST"])
def signal():

    if not signal_lock.acquire(blocking=False):
        return jsonify(
            status="error",
            message="A test is already running."
        ), 409

    connection = None

    try:
        connection = websocket.create_connection(
            DERIV_URL,
            timeout=10
        )

        connection.send(json.dumps({
            "ticks_history": SYMBOL,
            "count": 20,
            "end": "latest",
            "style": "ticks"
        }))

        response = json.loads(connection.recv())

        if "error" in response:
            raise ValueError("Market history request failed")

        prices = response.get(
            "history", {}
        ).get("prices", [])

        if len(prices) < 20:
            raise ValueError("Not enough price data")

        first_price = float(prices[0])
        last_price = float(prices[-1])

        if last_price > first_price:
            direction = "UP"
        elif last_price < first_price:
            direction = "DOWN"
        else:
            direction = "SIDEWAYS"

        decision_time = time.time()

        record = {
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "symbol": SYMBOL,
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

            deadline = time.monotonic() + 25
            previous_epoch = decision_time
            future = []

            while len(future) < EVALUATION_TICKS + 1:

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

            entry = future[0]
            expiry = future[-1]

            if entry == expiry:
                result = "TIE"
            elif (expiry > entry) == (direction == "UP"):
                result = "WIN"
            else:
                result = "LOSS"

            record.update(
                entry_price=entry,
                expiry_price=expiry,
                result=result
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
        finally:
            signal_lock.release()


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

<h1>Deriv Trading Bot</h1>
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

    <h2>Total Signals: {{ stats.total }}</h2>

    <p>
        Wins: {{ stats.wins }} |
        Losses: {{ stats.losses }} |
        Ties: {{ stats.ties }} |
        Skipped: {{ stats.skipped }}
    </p>

    <h2>Directional Accuracy:
        {% if stats.accuracy is not none %}
            {{ stats.accuracy }}%
        {% else %}
            Not tested yet
        {% endif %}
    </h2>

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
                <th>Direction</th>
                <th>First Price</th>
                <th>Latest Price</th>
                <th>Entry Price</th>
                <th>Expiry Price</th>
                <th>Result</th>
            </tr>

            {% for s in signals|reverse %}

            <tr>
                <td>{{ s.timestamp }}</td>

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
    }, 3000);
}

async function generateSignal(button) {

    button.disabled = true;

    document.getElementById("message").textContent =
        "Testing next 10 ticks...";

    try {
        const response = await fetch("/signal", {
            method: "POST",
            headers: {"X-Bot-Request": "1"},
            cache: "no-store"
        });

        const data = await response.json();

        if (!response.ok || data.status !== "connected") {
            throw new Error(data.message || "Signal failed");
        }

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
