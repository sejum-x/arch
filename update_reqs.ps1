$services = @(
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
    "notification_service"
)

$content = @"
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
deprecated
googleapis-common-protos
PyJWT
neo4j
redis
"@

foreach ($service in $services) {
    if (Test-Path $service) {
        $path = Join-Path $service "requirements.txt"
        Set-Content -Path $path -Value $content
        Write-Host "Updated $path"
    } else {
        Write-Host "Warning: Service directory $service not found"
    }
}
