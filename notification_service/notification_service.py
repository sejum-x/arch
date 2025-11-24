import asyncio
import json
import pika
import threading
import os
import time
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()
clients = set()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        clients.remove(websocket)

async def notify_clients(message: str):
    disconnected = set()
    for client in clients:
        try:
            await client.send_text(message)
        except Exception:
            disconnected.add(client)
    for dc in disconnected:
        clients.remove(dc)

def rabbitmq_consumer_loop():
    rb_host = os.getenv("RABBITMQ_HOST", "localhost")
    while True:
        try:
            print(f"Connecting to RabbitMQ at {rb_host}...")
            connection = pika.BlockingConnection(pika.ConnectionParameters(rb_host))
            channel = connection.channel()
            channel.exchange_declare(exchange="processed.data", exchange_type="topic")
            channel.queue_declare(queue="notify.queue")
            channel.queue_bind(queue="notify.queue", exchange="processed.data", routing_key="processed.*")

            def callback(ch, method, properties, body):
                message = body.decode()
                print(f"Received from RabbitMQ: {message}")
                asyncio.run(notify_clients(message))

            channel.basic_consume(queue="notify.queue", on_message_callback=callback, auto_ack=True)
            print("Started RabbitMQ consumer for notifications")
            channel.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            print("Connection lost, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(5)

@app.on_event("startup")
def startup_event():
    threading.Thread(target=rabbitmq_consumer_loop, daemon=True).start()
