import asyncio
import json
import logging
import os

import aio_pika
from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Configuration
SERVICE_NAME_VAL = "ocr_service"
rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
JAEGER_HOST = "localhost"
JAEGER_PORT = 6831
INPUT_EXCHANGE_NAME = "analysis_exchange"
INPUT_QUEUE_NAME = "q_ocr_analysis"
# We bind to both image and pdf
INPUT_ROUTING_KEYS = ["ingestion.image", "ingestion.pdf"]
OUTPUT_EXCHANGE_NAME = "ocr_results_exchange"

# Logging setup
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(SERVICE_NAME_VAL)

# OpenTelemetry setup
resource = Resource(attributes={SERVICE_NAME: SERVICE_NAME_VAL})
provider = TracerProvider(resource=resource)
jaeger_exporter = JaegerExporter(
    agent_host_name=JAEGER_HOST,
    agent_port=JAEGER_PORT,
)
processor = BatchSpanProcessor(jaeger_exporter)
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)
tracer = trace.get_tracer(__name__)

app = FastAPI(title="OCR Service")

async def process_ocr(message: aio_pika.IncomingMessage):
    async with message.process():
        with tracer.start_as_current_span("process_ocr"):
            body = json.loads(message.body)
            logger.info(f"Received OCR task: {body}")
            
            # Mock Processing
            await asyncio.sleep(1) # Mock Tesseract
            
            result = {
                "original_task": body,
                "extracted_text": "MOCKED EXTRACTED TEXT FROM IMAGE/PDF",
                "confidence": 0.95,
                "status": "completed"
            }
            
            # Publish result
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel()
                exchange = await channel.declare_exchange(
                    OUTPUT_EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC
                )
                
                await exchange.publish(
                    aio_pika.Message(
                        body=json.dumps(result).encode(),
                        content_type="application/json"
                    ),
                    routing_key="results.ocr"
                )
                logger.info(f"Published OCR result: {result}")

@app.on_event("startup")
async def startup_event():
    loop = asyncio.get_event_loop()
    loop.create_task(consume())

async def consume():
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel()
    
    # Declare input exchange and queue
    exchange = await channel.declare_exchange(
        INPUT_EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC
    )
    queue = await channel.declare_queue(INPUT_QUEUE_NAME, durable=True)
    
    # Bind to multiple keys
    for key in INPUT_ROUTING_KEYS:
        await queue.bind(exchange, routing_key=key)
    
    logger.info(f"Waiting for messages in {INPUT_QUEUE_NAME}...")
    await queue.consume(process_ocr)
