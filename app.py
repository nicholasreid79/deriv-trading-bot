from flask import Flask, jsonify
import websocket
import json

app = Flask(__name__)

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"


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

        request = {
            "active_symbols": "brief"
        }

        connection.send(json.dumps(request))
        response = json.loads(connection.recv())

        if "error" in response:
            return jsonify({
                "status": "error",
                "message": response["error"].get("message", "Deriv returned an error")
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
