import pika, json
import threading
import os
import time
from fastapi import FastAPI, BackgroundTasks, HTTPException

app = FastAPI()

# Global variables for RabbitMQ
conn = None
ch = None

def connect_rabbitmq():
    global conn, ch
    rb_host = os.getenv("RABBITMQ_HOST", "localhost")
    retries = 5
    while retries > 0:
        try:
            print(f"Connecting to RabbitMQ at {rb_host}...")
            conn = pika.BlockingConnection(pika.ConnectionParameters(rb_host, 5672))
            ch = conn.channel()
            ch.exchange_declare(exchange="raw.data", exchange_type="topic")
            ch.exchange_declare(exchange="processed.data", exchange_type="topic")
            ch.queue_declare(queue="processed.queue")
            ch.queue_bind(queue="processed.queue", exchange="processed.data", routing_key="processed.*")
            print("Successfully connected to RabbitMQ")
            return
        except pika.exceptions.AMQPConnectionError as e:
            print(f"Connection failed, retrying in 5s... ({retries} retries left)")
            retries -= 1
            time.sleep(5)
    print("Could not connect to RabbitMQ after retries.")

@app.on_event("startup")
def startup_event():
    connect_rabbitmq()
    # Start consumer in background thread
    threading.Thread(target=consume_processed, daemon=True).start()

results = {}


@app.post("/orchestrate")
def orchestrate(payload: dict, bg: BackgroundTasks):
    ws_id = payload.get("ws_id")
    published = []

    if "text" in payload:
        ch.basic_publish(
            exchange="raw.data",
            routing_key="raw.text",
            body=json.dumps({"ws_id": ws_id, "text": payload["text"]})
        )
        published.append("text")
    if "image_path" in payload:
        ch.basic_publish(
            exchange="raw.data",
            routing_key="raw.image",
            body=json.dumps({"ws_id": ws_id, "image_path": payload["image_path"]})
        )
        published.append("image")
    if not published:
        raise HTTPException(status_code=400, detail="Payload must contain at least one known data type")

    return {"status": "sent for analysis", "ws_id": ws_id, "published": published}

@app.get("/results/{ws_id}")
def get_results(ws_id: str):
    return results.get(ws_id, {"error": "not ready"})


def callback(ch, method, properties, body):
    msg = json.loads(body)
    ws_id = msg.get("ws_id")
    if ws_id is not None:
        results.setdefault(ws_id, {}).update({method.routing_key: msg})
        print(f"Received {method.routing_key} for ws_id={ws_id}: {msg}")


def consume_processed():
    rb_host = os.getenv("RABBITMQ_HOST", "localhost")
    while True:
        try:
            consume_conn = pika.BlockingConnection(pika.ConnectionParameters(rb_host, 5672))
            consume_ch = consume_conn.channel()
            consume_ch.exchange_declare(exchange="processed.data", exchange_type="topic")
            consume_ch.queue_declare(queue="processed.queue")
            consume_ch.queue_bind(queue="processed.queue", exchange="processed.data", routing_key="processed.*")
            consume_ch.basic_consume(queue="processed.queue", on_message_callback=callback, auto_ack=True)
            print("Started processed.data consumer")
            consume_ch.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            print("Consumer connection lost, reconnecting in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"Consumer error: {e}")
            time.sleep(5)

# Thread starting moved to startup_event
