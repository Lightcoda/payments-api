from flask import Flask, request, jsonify
import logging
import psycopg2
import psycopg2.extras
import hvac
import redis
import base64
import os
import time
import threading
import pika
import json
from datetime import datetime, timezone


app = Flask(__name__)
app.logger.setLevel(logging.INFO)

OPENBAO_ADDR = os.environ.get("OPENBAO_ADDR", "http://192.168.168.X:8200")
ROLE_ID = os.environ.get("OPENBAO_ROLE_ID")
SECRET_ID_PATH = os.environ.get("SECRET_ID_PATH", "/run/secrets/secret_id")
TRANSIT_KEY = os.environ.get("TRANSIT_KEY", "pan-encryption")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "guest")


client = hvac.Client(url=OPENBAO_ADDR)
redis_client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)


def login_approle():
    with open(SECRET_ID_PATH, "r") as f:
        secret_id = f.read().strip()
    resp = client.auth.approle.login(role_id=ROLE_ID, secret_id=secret_id)
    client.token = resp["auth"]["client_token"]


def ensure_authenticated():
    try:
        if client.is_authenticated():
            return
    except Exception:
        pass
    login_approle()


def encrypt_card(card):
    ensure_authenticated()
    encoded = base64.b64encode(card.encode()).decode()
    resp = client.secrets.transit.encrypt_data(name=TRANSIT_KEY, plaintext=encoded)
    return resp["data"]["ciphertext"]

def publish_transaction_event(token):
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credentials)
    )
    channel = connection.channel()
    channel.queue_declare(queue='transactions', durable=True, arguments={'x-queue-type': 'quorum'})
 
    message = {
        "token": token,
        "time": datetime.now(timezone.utc).isoformat()
    }
 
    channel.basic_publish(
        exchange='',
        routing_key='transactions',
        body=json.dumps(message)
    )
    connection.close()



@app.route('/payments', methods=['POST'])
def handle_payment():
    try:
        data = request.json

        encrypted_card = encrypt_card(data['string'])

        redis_client.rpush("data", json.dumps({"order_id": data['order_id'],"encrypted_card": encrypted_card, "amount": data['amount'], "timestamp": data['timestamp']}))
        app.logger.info(f"Payment is done")
        publish_transaction_event(data['order_id'])

        return jsonify({'status': 'success'}), 201
    except Exception as e:
        print("Error:", e)
        return jsonify({'error': str(e)}), 500


if __name__ == '__main__':
    login_approle()
    app.run(host='0.0.0.0', port=5000, debug=False)