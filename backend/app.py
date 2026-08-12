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
import json
from datetime import datetime, timezone


OPENBAO_ADDR = os.environ.get("OPENBAO_ADDR", "http://192.168.168.X:8200")
ROLE_ID = os.environ.get("OPENBAO_ROLE_ID")
SECRET_ID_PATH = os.environ.get("SECRET_ID_PATH", "/run/secrets/secret_id")
TRANSIT_KEY = os.environ.get("TRANSIT_KEY", "pan-encryption")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")


output_dir = "/app/output"
os.makedirs(output_dir, exist_ok=True) #bank
file_path = os.path.join(output_dir, "bank.txt")

client = hvac.Client(url=OPENBAO_ADDR)
redis_client = redis.Redis(
    host=REDIS_HOST, 
    port=6379, 
    decode_responses=True,
    socket_timeout=10,        # Таймаут сокета больше таймаута BRPOP
    socket_connect_timeout=5, # Таймаут на подключение
    retry_on_timeout=True
)
_db_creds_lock = threading.Lock()
_db_creds = {"username": None, "password": None, "expires_at": 0}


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

def consume_tokens():
    try:
        result = redis_client.brpop("data", timeout=5)
        if result is None:
            return None  # Данных в очереди пока нет
        
        _, raw = result
        payload = json.loads(raw)
        return (
            payload["order_id"],
            payload["encrypted_card"],
            payload["amount"],
            payload["timestamp"]
        )
    except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError) as e:
        app.logger.warning(f"Redis timeout or connection error: {e}")
        return None

def get_db_creds(force_refresh=False):
    with _db_creds_lock:
        if not force_refresh and time.time() < _db_creds["expires_at"]:
            return _db_creds["username"], _db_creds["password"]
        ensure_authenticated()
        resp = client.secrets.database.generate_credentials(name="flask-app")
        _db_creds["username"] = resp["data"]["username"]
        _db_creds["password"] = resp["data"]["password"]
        _db_creds["expires_at"] = time.time() + resp["lease_duration"] - 60
        return _db_creds["username"], _db_creds["password"]


def get_db_connection():
    username, password = get_db_creds()
    try:
        return psycopg2.connect(
            host="postgres", database="payments_db",
            user=username, password=password, port="5432",
            sslmode="prefer", connect_timeout=5,
        )
    except psycopg2.OperationalError:
        username, password = get_db_creds(force_refresh=True)
        return psycopg2.connect(
            host="postgres", database="payments_db",
            user=username, password=password, port="5432",
            sslmode="prefer", connect_timeout=5,
        )


def encrypt_string(string):
    ensure_authenticated()
    encoded = base64.b64encode(string.encode()).decode()
    resp = client.secrets.transit.encrypt_data(name=TRANSIT_KEY, plaintext=encoded)
    return resp["data"]["ciphertext"]

def decrypt_string(ciphertext):
    ensure_authenticated()
    resp = client.secrets.transit.decrypt_data(name=TRANSIT_KEY, ciphertext=ciphertext)
    return base64.b64decode(resp["data"]["plaintext"]).decode()



def handle_payment():
    tokens = consume_tokens()
    if tokens is None:
        return False # Ничего не обработали

    order_id, encrypted_card, amount, timestamp = tokens
    card_data = decrypt_string(encrypted_card)
    pan = card_data[:16]
    encrypted_pan = encrypt_string(pan)
    with open(file_path, "a", encoding="utf-8") as f:
        f.write(f"{order_id} {card_data} {timestamp}\n")
        f.flush()
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            # Обратите внимание: в вашем INSERT было 5 параметров в SQL, но вы передавали 4 аргумента
            cur.execute("""
                INSERT INTO payments (order_id, pan, amount, status, timestamp)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id
            """, (
                order_id,
                encrypted_pan,
                amount,
                "success", # Также исправлена опечатка "sucess" -> "success"
                timestamp
            ))
            conn.commit()
    finally:
        conn.close()
    
    return True


if __name__ == '__main__':
    login_approle()
    get_db_creds()
    while True:
        handle_payment()