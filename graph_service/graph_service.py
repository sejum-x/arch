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
SERVICE_NAME_VAL = "graph_service"
rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
JAEGER_HOST = "localhost"
JAEGER_PORT = 6831
RESULTS_QUEUE_NAME = "q_graph_processing"

# Exchanges to listen to
SOURCE_EXCHANGES = [
    "video_results_exchange",
    "audio_results_exchange",
    "ocr_results_exchange"
]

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

app = FastAPI(title="Graph Processing Service")

async def process_result(message: aio_pika.IncomingMessage):
    async with message.process():
        with tracer.start_as_current_span("process_graph_update"):
            body = json.loads(message.body)
            logger.info(f"Received result for graph update: {body}")
            
            # Mock Neo4j Update
            # In a real app, we would parse the body and run Cypher queries
            logger.info("Mocking Neo4j update: Creating nodes and relationships...")
            await asyncio.sleep(0.5) # Mock DB latency
            logger.info("Graph updated successfully.")

@app.get("/graph/{workspace_id}")
async def get_graph(workspace_id: str):
    with tracer.start_as_current_span("get_graph_data"):
        logger.info(f"Fetching graph data for workspace: {workspace_id}")
        # Mock Graph Data
        # In a real app, we would query Neo4j for nodes/edges related to this workspace
        mock_graph = {
            "workspace_id": workspace_id,
            "nodes": [
                {"id": "n1", "label": "Person", "properties": {"name": "John Doe"}},
                {"id": "n2", "label": "Location", "properties": {"city": "New York"}}
            ],
            "edges": [
                {"source": "n1", "target": "n2", "type": "LIVES_IN"}
            ]
        }
        return mock_graph

@app.on_event("startup")
async def startup_event():
    loop = asyncio.get_event_loop()
    loop.create_task(consume())

async def consume():
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel()
    
    queue = await channel.declare_queue(RESULTS_QUEUE_NAME, durable=True)
    
    # Bind queue to all source exchanges
    for exchange_name in SOURCE_EXCHANGES:
        # We need to declare them to ensure they exist (though producers should have)
        exchange = await channel.declare_exchange(
            exchange_name, aio_pika.ExchangeType.TOPIC
        )
        # Bind to all topics in that exchange
        await queue.bind(exchange, routing_key="#")
        logger.info(f"Bound {RESULTS_QUEUE_NAME} to {exchange_name}")
    
    logger.info(f"Waiting for messages in {RESULTS_QUEUE_NAME}...")
    await queue.consume(process_result)
