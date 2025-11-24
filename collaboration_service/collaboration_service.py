import logging
import uuid
from typing import Dict, List, Optional, Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, EmailStr
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Configuration
SERVICE_NAME_VAL = "collaboration_service"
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

app = FastAPI(title="Collaboration Service")

# In-Memory State
# Structure: {workspace_id: {user_id: role}}
PERMISSIONS: Dict[str, Dict[str, str]] = {}
# Structure: {workspace_id: [invited_email]}
INVITES: Dict[str, List[str]] = {}

# Models
class InviteRequest(BaseModel):
    email: EmailStr
    role: Literal["viewer", "editor", "admin"]

class RoleUpdate(BaseModel):
    role: Literal["viewer", "editor", "admin"]

# Mock User Context (In real app, this comes from JWT middleware)
CURRENT_USER_ID = "admin_user_id"
CURRENT_USER_ROLE = "admin" # Global admin for simplicity in this mock

def check_admin_access(ws_id: str):
    # Mock check: In reality, we'd check PERMISSIONS[ws_id][CURRENT_USER_ID] == 'admin'
    # For this MVP, we assume the requester is always an admin if they are "admin_user_id"
    if CURRENT_USER_ID != "admin_user_id":
         raise HTTPException(status_code=403, detail="Insufficient permissions")
    return True

@app.post("/workspaces/{ws_id}/invites")
def invite_user(ws_id: str, invite: InviteRequest):
    check_admin_access(ws_id)
    
    if ws_id not in INVITES:
        INVITES[ws_id] = []
    
    if invite.email in INVITES[ws_id]:
        raise HTTPException(status_code=400, detail="User already invited")
    
    INVITES[ws_id].append(invite.email)
    logger.info(f"Invited {invite.email} to workspace {ws_id} as {invite.role}")
    
    # In a real app, we would send an email here.
    return {"status": "invited", "email": invite.email, "role": invite.role}

@app.put("/workspaces/{ws_id}/members/{user_id}")
def update_member_role(ws_id: str, user_id: str, role_update: RoleUpdate):
    check_admin_access(ws_id)
    
    if ws_id not in PERMISSIONS:
        PERMISSIONS[ws_id] = {}
        
    PERMISSIONS[ws_id][user_id] = role_update.role
    logger.info(f"Updated role for {user_id} in {ws_id} to {role_update.role}")
    
    return {"status": "updated", "user_id": user_id, "new_role": role_update.role}

@app.delete("/workspaces/{ws_id}/members/{user_id}")
def remove_member(ws_id: str, user_id: str):
    check_admin_access(ws_id)
    
    if ws_id in PERMISSIONS and user_id in PERMISSIONS[ws_id]:
        del PERMISSIONS[ws_id][user_id]
        logger.info(f"Removed {user_id} from {ws_id}")
        return {"status": "removed", "user_id": user_id}
    
    raise HTTPException(status_code=404, detail="Member not found")

# RabbitMQ Connection (Required for consistency, even if not used for logic)
import aio_pika
import os

rb_host = os.getenv("RABBITMQ_HOST", "localhost")
rb_user = os.getenv("RABBITMQ_USER", "guest")
rb_pass = os.getenv("RABBITMQ_PASS", "guest")
RABBITMQ_URL = f"amqp://{rb_user}:{rb_pass}@{rb_host}/"
rmq_connection = None

@app.on_event("startup")
async def startup_event():
    global rmq_connection
    try:
        rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
        logger.info("Connected to RabbitMQ")
    except Exception as e:
        logger.error(f"Failed to connect to RabbitMQ: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    if rmq_connection:
        await rmq_connection.close()
        logger.info("Closed RabbitMQ connection")
