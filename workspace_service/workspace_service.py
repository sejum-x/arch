import asyncio
import json
import logging
import uuid
from typing import Dict, List, Optional, Literal

import aio_pika
import requests
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, HttpUrl
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

import os

# Configuration
SERVICE_NAME_VAL = "workspace_service"
rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
JAEGER_HOST = "localhost"
JAEGER_PORT = 6831
ANALYSIS_EXCHANGE_NAME = "analysis_exchange"
GRAPH_SERVICE_URL = "http://localhost:8006/graph" # Assuming Graph Service runs on 8006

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

app = FastAPI(title="Workspace Service")

# In-Memory State
PROJECTS: Dict[str, dict] = {}

# Models
class ProjectCreate(BaseModel):
    name: str
    description: Optional[str] = None

class ProjectUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None

class ArtifactIngest(BaseModel):
    source_url: HttpUrl
    type: Literal["video", "image", "pdf", "audio"]

# RabbitMQ Globals
rmq_connection = None
rmq_channel = None
rmq_exchange = None

@app.on_event("startup")
async def startup_event():
    global rmq_connection, rmq_channel, rmq_exchange
    try:
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        rmq_channel = await rmq_connection.channel()
        rmq_exchange = await rmq_channel.declare_exchange(
            ANALYSIS_EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC
        )
        logger.info("Connected to RabbitMQ and declared exchange")
    except Exception as e:
        logger.error(f"Failed to connect to RabbitMQ: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    if rmq_connection:
        await rmq_connection.close()
        logger.info("Closed RabbitMQ connection")

async def publish_ingestion_task(message: dict):
    if not rmq_exchange:
        logger.error("RabbitMQ exchange not initialized")
        return

    try:
        routing_key = f"ingestion.{message['type']}"
        await rmq_exchange.publish(
            aio_pika.Message(
                body=json.dumps(message).encode(),
                content_type="application/json"
            ),
            routing_key=routing_key
        )
        logger.info(f"Published ingestion task to {routing_key}: {message}")
    except Exception as e:
        logger.error(f"Failed to publish message: {e}")

# --- Project Management Endpoints ---

@app.get("/workspaces")
def list_workspaces():
    return list(PROJECTS.values())

@app.post("/workspaces")
def create_workspace(project: ProjectCreate):
    ws_id = str(uuid.uuid4())
    new_project = {
        "id": ws_id,
        "name": project.name,
        "description": project.description,
        "artifacts": []
    }
    PROJECTS[ws_id] = new_project
    logger.info(f"Created workspace: {ws_id}")
    return new_project

@app.get("/workspaces/{ws_id}")
def get_workspace(ws_id: str):
    if ws_id not in PROJECTS:
        raise HTTPException(status_code=404, detail="Workspace not found")
    return PROJECTS[ws_id]

@app.put("/workspaces/{ws_id}")
def update_workspace(ws_id: str, project: ProjectUpdate):
    if ws_id not in PROJECTS:
        raise HTTPException(status_code=404, detail="Workspace not found")
    
    current_project = PROJECTS[ws_id]
    if project.name:
        current_project["name"] = project.name
    if project.description:
        current_project["description"] = project.description
    
    PROJECTS[ws_id] = current_project
    return current_project

@app.delete("/workspaces/{ws_id}")
def delete_workspace(ws_id: str):
    if ws_id not in PROJECTS:
        raise HTTPException(status_code=404, detail="Workspace not found")
    del PROJECTS[ws_id]
    return {"status": "deleted", "id": ws_id}

# --- Data Ingestion Endpoint ---

@app.post("/workspaces/{ws_id}/artifacts")
async def ingest_artifact(ws_id: str, artifact: ArtifactIngest, background_tasks: BackgroundTasks):
    if ws_id not in PROJECTS:
        raise HTTPException(status_code=404, detail="Workspace not found")
    
    with tracer.start_as_current_span("ingest_artifact"):
        # 1. Save metadata to project
        artifact_data = {
            "id": str(uuid.uuid4()),
            "source_url": str(artifact.source_url),
            "type": artifact.type,
            "status": "ingesting"
        }
        PROJECTS[ws_id]["artifacts"].append(artifact_data)
        
        # 2. Publish to RabbitMQ
        task_message = {
            "ws_id": ws_id,
            "artifact_id": artifact_data["id"],
            "source_url": str(artifact.source_url),
            "type": artifact.type
        }
        background_tasks.add_task(publish_ingestion_task, task_message)
        
        return {"status": "ingestion_started", "artifact": artifact_data}

# --- Graph Interaction Endpoint ---

@app.get("/workspaces/{ws_id}/graph")
def get_workspace_graph(ws_id: str):
    if ws_id not in PROJECTS:
        raise HTTPException(status_code=404, detail="Workspace not found")
    
    # Proxy request to Graph Service
    try:
        # In a real scenario, we'd use service discovery or env vars for the URL
        # Assuming Graph Service is running locally on port 8006
        response = requests.get(f"{GRAPH_SERVICE_URL}/{ws_id}", timeout=5)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        logger.error(f"Failed to fetch graph data: {e}")
        raise HTTPException(status_code=502, detail="Failed to fetch graph data")
