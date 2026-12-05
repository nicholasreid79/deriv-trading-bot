
from flask import Flask, jsonify

app = Flask(__name__)

@app.route("/")
def home():
    return jsonify({
        "status": "online",
        "bot": "Deriv Trading Bot",
        "mode": "demo_only",
        "trading_enabled": False,
        "message": "Bot service is running. No trades are being placed."
    })

@app.route("/health")
def health():
    return jsonify({"status": "healthy"})

