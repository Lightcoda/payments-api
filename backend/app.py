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
import pika
from datetime import datetime, timezone

OPENBAO_ADDR = os.environ.get("OPENBAO_ADDR", "http://192.168.168.X:8200")
NOPENBAO_ADDR = os.environ.get("NOPENBAO_ADDR")
ROLE_ID = os.environ.get("OPENBAO_ROLE_ID")
SECRET_ID_PATH = os.environ.get("SECRET_ID_PATH", "/run/secrets/secret_id")
NROLE_ID = os.environ.get("NEIGHBOR_ROLE_ID")
NSECRET_ID_PATH = os.environ.get("NEIGHBOR_SECRET_ID_PATH", "/run/secrets/neighbor_secret_id")
TRANSIT_KEY = os.environ.get("TRANSIT_KEY", "pan-encryption")
NTRANSIT_KEY = os.environ.get("NTRANSIT_KEY", "pan-encryption")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "guest")
RABBITMQ_QUEUE = os.environ.get("RABBITMQ_QUEUE", "payments_sync_queue")

output_dir = "/app/output"
os.makedirs(output_dir, exist_ok=True)
file_path = os.path.join(output_dir, "bank.txt")

client = hvac.Client(url=OPENBAO_ADDR)
nclient = hvac.Client(url=NOPENBAO_ADDR) if NOPENBAO_ADDR else None

redis_client = redis.Redis(
    host=REDIS_HOST, 
    port=6379, 
    decode_responses=True,
    socket_timeout=10,
    socket_connect_timeout=5,
    retry_on_timeout=True
)

_db_creds_lock = threading.Lock()
_db_creds = {"username": None, "password": None, "expires_at": 0}


class RabbitPublisher:
    def __init__(self):
        self.connection = None
        self.channel = None

    def _connect(self):
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                credentials=credentials,
                heartbeat=600,
                blocked_connection_timeout=300
            )
        )
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)

    def send(self, payload):
        try:
            if not self.connection or self.connection.is_closed or self.channel.is_closed:
                self._connect()

            self.channel.basic_publish(
                exchange='',
                routing_key=RABBITMQ_QUEUE,
                body=payload,
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent
                )
            )
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError, Exception) as e:
            logging.warning(f"RabbitMQ connection lost, retrying: {e}")
            self._connect()
            self.channel.basic_publish(
                exchange='',
                routing_key=RABBITMQ_QUEUE,
                body=payload,
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent
                )
            )

rabbit_publisher = RabbitPublisher()


def login_approle(client_obj, secret_id_path, role_id):
    with open(secret_id_path, "r") as f:
        secret_id = f.read().strip()
    resp = client_obj.auth.approle.login(role_id=role_id, secret_id=secret_id)
    client_obj.token = resp["auth"]["client_token"]


def ensure_authenticated(client_obj, secret_id_path, role_id):
    try:
        if client_obj.is_authenticated():
            return
    except Exception:
        pass
    login_approle(client_obj, secret_id_path, role_id)


def consume_tokens():
    try:
        result = redis_client.brpop("data", timeout=5)
        if result is None:
            return None
        
        _, raw = result
        payload = json.loads(raw)
        return (
            payload["order_id"],
            payload["encrypted_card"],
            payload["amount"],
            payload["timestamp"]
        )
    except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError):
        return None


def get_db_creds(force_refresh, client_obj, secret_id_path, role_id):
    with _db_creds_lock:
        if not force_refresh and time.time() < _db_creds["expires_at"]:
            return _db_creds["username"], _db_creds["password"]
        ensure_authenticated(client_obj, secret_id_path, role_id)
        resp = client_obj.secrets.database.generate_credentials(name="flask-app")
        _db_creds["username"] = resp["data"]["username"]
        _db_creds["password"] = resp["data"]["password"]
        _db_creds["expires_at"] = time.time() + resp["lease_duration"] - 60
        return _db_creds["username"], _db_creds["password"]


def get_db_connection(client_obj, secret_id_path, role_id):
    username, password = get_db_creds(False, client_obj, secret_id_path, role_id)
    try:
        return psycopg2.connect(
            host="postgres", database="payments_db",
            user=username, password=password, port="5432",
            sslmode="prefer", connect_timeout=5,
        )
    except psycopg2.OperationalError:
        username, password = get_db_creds(True, client_obj, secret_id_path, role_id)
        return psycopg2.connect(
            host="postgres", database="payments_db",
            user=username, password=password, port="5432",
            sslmode="prefer", connect_timeout=5,
        )


def encrypt_string(string, client_obj, secret_id_path, role_id, name):
    ensure_authenticated(client_obj, secret_id_path, role_id)
    encoded = base64.b64encode(string.encode()).decode()
    resp = client_obj.secrets.transit.encrypt_data(name=name, plaintext=encoded)
    return resp["data"]["ciphertext"]


def decrypt_string(ciphertext, client_obj, secret_id_path, role_id, name):
    ensure_authenticated(client_obj, secret_id_path, role_id)
    resp = client_obj.secrets.transit.decrypt_data(name=name, ciphertext=ciphertext)
    return base64.b64decode(resp["data"]["plaintext"]).decode()


def get_rabbitmq_connection():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            credentials=credentials,
            heartbeat=600,
            blocked_connection_timeout=300
        )
    )


def send_to_rabbit(order_id, pan, amount, timestamp, name):
    if not nclient or not NROLE_ID or not NSECRET_ID_PATH:
        return

    payload = json.dumps({
        "order_id": order_id,
        "encrypted_pan": pan,
        "amount": amount,
        "timestamp": timestamp
    })

    rabbit_publisher.send(payload)


def rabbit_consumer_worker():
    while True:
        try:
            connection = get_rabbitmq_connection()
            channel = connection.channel()
            channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                try:
                    data = json.loads(body)
                    pan = decrypt_string(data["encrypted_pan"],nclient,NSECRET_ID_PATH, NROLE_ID, NTRANSIT_KEY)
                    my_pan = encrypt_string(pan, client, SECRET_ID_PATH,ROLE_ID, TRANSIT_KEY)
                    conn = get_db_connection(client, SECRET_ID_PATH, ROLE_ID)
                    try:
                        with conn.cursor() as cur:
                            cur.execute("""
                                INSERT INTO payments (order_id, pan, amount, status, timestamp)
                                VALUES (%s, %s, %s, %s, %s)
                                ON CONFLICT (order_id) DO NOTHING
                            """, (
                                data["order_id"],
                                my_pan,
                                data["amount"],
                                "synced",
                                data["timestamp"]
                            ))
                            conn.commit()
                    finally:
                        conn.close()

                    ch.basic_ack(delivery_tag=method.delivery_tag)

                except Exception as e:
                    logging.error(f"Error processing RabbitMQ message: {e}")
                    time.sleep(2)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue=RABBITMQ_QUEUE, on_message_callback=callback)
            channel.start_consuming()

        except Exception as e:
            logging.error(f"RabbitMQ consumer connection lost: {e}. Reconnecting in 5s...")
            time.sleep(5)


def handle_payment():
    tokens = consume_tokens()
    if tokens is None:
        return False

    order_id, encrypted_card, amount, timestamp = tokens
    card_data = decrypt_string(encrypted_card, client, SECRET_ID_PATH, ROLE_ID, TRANSIT_KEY)
    pan = card_data[:16]
    card_data = card_data[:16] + " " + card_data[16:18] + "/" + card_data[18:20] + " " + card_data[20:]

    encrypted_pan = encrypt_string(pan, client, SECRET_ID_PATH, ROLE_ID, TRANSIT_KEY)

    with open(file_path, "a", encoding="utf-8") as f:
        f.write(f"{order_id} {card_data} {timestamp}\n")
        f.flush()

    conn = get_db_connection(client, SECRET_ID_PATH, ROLE_ID)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO payments (order_id, pan, amount, status, timestamp)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id
            """, (
                order_id,
                encrypted_pan,
                amount,
                "success",
                timestamp
            ))
            conn.commit()
    finally:
        conn.close()

    try:
        send_to_rabbit(order_id, encrypted_pan, amount, timestamp, NTRANSIT_KEY)
    except Exception as e:
        logging.error(f"Failed to sync record {order_id} via RabbitMQ: {e}")

    return True


if __name__ == '__main__':
    login_approle(client, SECRET_ID_PATH, ROLE_ID)
    if nclient and NROLE_ID and NSECRET_ID_PATH:
        login_approle(nclient, NSECRET_ID_PATH, NROLE_ID)

    get_db_creds(True, client, SECRET_ID_PATH, ROLE_ID)

    consumer_thread = threading.Thread(target=rabbit_consumer_worker, daemon=True)
    consumer_thread.start()

    while True:
        handle_payment()
