import pika, json, os, time, threading
from fastapi import FastAPI

app = FastAPI()

def consume_image():
    rb_host = os.getenv("RABBITMQ_HOST", "localhost")
    while True:
        try:
            print(f"Connecting to RabbitMQ at {rb_host}...")
            conn = pika.BlockingConnection(pika.ConnectionParameters(rb_host, 5672))
            ch = conn.channel()
            ch.exchange_declare(exchange="raw.data", exchange_type="topic")
            ch.exchange_declare(exchange="processed.data", exchange_type="topic")
            ch.queue_declare(queue="image.queue")
            ch.queue_bind(queue="image.queue", exchange="raw.data", routing_key="raw.image")
            
            def callback(ch, method, props, body):
                print(f"Received message: {body}")
                req = json.loads(body)

                info = "dimensions=800x600"
                ch.basic_publish(
                    exchange="processed.data",
                    routing_key="processed.image",
                    body=json.dumps({"ws_id": req["ws_id"], "info": info})
                )
                print("Published processed.image")

            ch.basic_consume(queue="image.queue", on_message_callback=callback, auto_ack=True)
            print("Started image consumer")
            ch.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            print("Connection lost, retrying in 5s...")
            time.sleep(5)
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(5)

@app.on_event("startup")
def startup_event():
    threading.Thread(target=consume_image, daemon=True).start()
