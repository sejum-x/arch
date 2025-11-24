import asyncio
import json
import logging
from typing import Literal

import aio_pika
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, HttpUrl
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

import os

# Configuration
SERVICE_NAME_VAL = "data_collection_service"
rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
JAEGER_HOST = "localhost"
JAEGER_PORT = 6831
EXCHANGE_NAME = "analysis_exchange"
ROUTING_KEY = "ingestion.tasks"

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

app = FastAPI(title="Data Collection Service")

# RabbitMQ Globals
rmq_connection = None
rmq_channel = None
rmq_exchange = None

class CollectRequest(BaseModel):
    source_url: HttpUrl
    type: Literal["video", "image", "pdf", "audio"]

@app.on_event("startup")
async def startup_event():
    global rmq_connection, rmq_channel, rmq_exchange
    try:
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        rmq_channel = await rmq_connection.channel()
        rmq_exchange = await rmq_channel.declare_exchange(
            EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC
        )
        logger.info("Connected to RabbitMQ and declared exchange")
    except Exception as e:
        logger.error(f"Failed to connect to RabbitMQ: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    if rmq_connection:
        await rmq_connection.close()
        logger.info("Closed RabbitMQ connection")

async def publish_message(message: dict):
    if not rmq_exchange:
        logger.error("RabbitMQ exchange not initialized")
        return

    try:
        # Dynamic routing key based on type (e.g., ingestion.video, ingestion.audio)
        routing_key = f"ingestion.{message['type']}"
        await rmq_exchange.publish(
            aio_pika.Message(
                body=json.dumps(message).encode(),
                content_type="application/json"
            ),
            routing_key=routing_key
        )
        logger.info(f"Published message to {routing_key}: {message}")
    except Exception as e:
        logger.error(f"Failed to publish message: {e}")

@app.post("/collect")
async def collect(request: CollectRequest, background_tasks: BackgroundTasks):
    with tracer.start_as_current_span("collect_operation"):
        logger.info(f"Received collection request: {request}")
        
        # Prepare message payload
        message = {
            "source_url": str(request.source_url),
            "type": request.type,
            "status": "pending"
        }
        
        # Publish to RabbitMQ in background to not block the response
        background_tasks.add_task(publish_message, message)
        
        return {"status": "accepted", "message": "Data collection started"}
