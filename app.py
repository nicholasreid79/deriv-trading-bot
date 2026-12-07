from flask import Flask, jsonify, render_template_string
import websocket
import json
from datetime import datetime, timezone
app = Flask(__name__)

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
SYMBOL = "1HZ100V"
signal_history = []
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
@app.route("/signal")
def signal():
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
            return jsonify({
                "status": "error",
                "message": response["error"].get("message")
            }), 502

        prices = response.get("history", {}).get("prices", [])

        if len(prices) < 2:
            return jsonify({
                "status": "error",
                "message": "Not enough price data"
            }), 502

        first_price = float(prices[0])
        last_price = float(prices[-1])

        if last_price > first_price:
            direction = "UP"
        elif last_price < first_price:
            direction = "DOWN"
        else:
            direction = "SIDEWAYS"
        signal_history.append({
                        "timestamp": 
            datetime.now(timezone.utc).isoformat(),
            "symbol": SYMBOL,
            "direction": direction,
            "first_price": first_price,
            "latest_price": last_price
        })

        if len(signal_history) > 100:
            signal_history.pop(0)

        return jsonify({
            "status": "connected",
            "symbol": SYMBOL,
            "direction": direction,
            "first_price": first_price,
            "latest_price": last_price,
            "trading_enabled": False,
            "message": "Signal only. No trades placed."
        })

    except Exception as error:
        return jsonify({
            "status": "error",
            "message": str(error)
        }), 502

    finally:
        if connection is not None:
            connection.close()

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
            <th>Latest Price</th>
        </tr>
        {% for s in signals|reverse %}
        <tr>
            <td>{{ s.timestamp }}</td>
            <td class="{{ s.direction }}">{{ s.direction }}</td>
            <td>{{ s.first_price }}</td>
            <td>{{ s.latest_price }}</td>
        </tr>
        {% endfor %}
    </table>
    </div>
</div>

<script>
async function generateSignal(button) {
    button.disabled = true;
    document.getElementById("message").textContent =
        "Generating signal...";
    try {
        const response = await fetch("/signal", {cache: "no-store"});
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
