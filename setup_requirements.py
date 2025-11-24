import os

# List of service directories
SERVICES = [
    "orchestrator_service",
    "workspace_service",
    "text_service",
    "image_service",
    "video_analysis_service",
    "audio_analysis_service",
    "ocr_service",
    "data_collection_service",
    "search_service",
    "graph_service",
    "user_service",
    "collaboration_service",
    "notification_service" # Included based on directory listing, just in case
]

# Content for requirements.txt
REQUIREMENTS_CONTENT = """
fastapi
uvicorn
python-multipart
httpx
requests
aio-pika
pika
opentelemetry-api
opentelemetry-sdk
opentelemetry-instrumentation-fastapi
opentelemetry-instrumentation-aio-pika
opentelemetry-exporter-jaeger
googleapis-common-protos==1.59.0
deprecated
PyJWT
neo4j
redis
email-validator
protobuf==4.25.3
"""

def main():
    base_dir = os.getcwd()
    # print(f"Working in: {base_dir}")
    
    for service in SERVICES:
        service_path = os.path.join(base_dir, service)
        if os.path.isdir(service_path):
            req_path = os.path.join(service_path, "requirements.txt")
            try:
                with open(req_path, "w") as f:
                    f.write(REQUIREMENTS_CONTENT)
                print(f"OK: {service}")
            except Exception as e:
                print(f"ERROR: {service} - {e}")
        else:
            print(f"SKIP: {service} (not found)")

if __name__ == "__main__":
    main()
