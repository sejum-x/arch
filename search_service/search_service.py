import asyncio
import json
import logging
from typing import List, Dict

import aio_pika
from fastapi import FastAPI, HTTPException
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

import os

# Configuration
SERVICE_NAME_VAL = "search_service"
rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
JAEGER_HOST = "localhost"
JAEGER_PORT = 6831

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

app = FastAPI(title="Search Service")

# RabbitMQ Global Connection (for potential future use or health checks)
rmq_connection = None

@app.on_event("startup")
async def startup_event():
    global rmq_connection
    try:
        # Robust reconnection logic is handled by aio_pika's connect_robust
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        logger.info("Connected to RabbitMQ")
    except Exception as e:
        logger.error(f"Failed to connect to RabbitMQ: {e}")
        # In a real scenario, we might want to retry or fail hard, 
        # but for this mock service we'll log and continue as the main functionality is HTTP.

@app.on_event("shutdown")
async def shutdown_event():
    if rmq_connection:
        await rmq_connection.close()
        logger.info("Closed RabbitMQ connection")

@app.get("/search")
async def search(query: str):
    with tracer.start_as_current_span("search_operation"):
        logger.info(f"Received search query: {query}")
        
        # Mock Logic
        if not query:
            raise HTTPException(status_code=400, detail="Query parameter is required")

        # Simulated rich search result
        mock_results = {
            "query": query,
            "results": {
                "images": [
                    "http://mock-source.com/photo1.jpg", 
                    "http://social-media.com/profile.png"
                ],
                "videos": [
                    "http://video-host.com/leaked_clip.mp4"
                ],
                "documents": [
                    "http://archive.org/report.pdf"
                ],
                "social_posts": [
                    "http://twitter.com/status/12345"
                ]
            }
        }
        
        return mock_results
