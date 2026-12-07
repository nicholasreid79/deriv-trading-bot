from flask import Flask, jsonify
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
