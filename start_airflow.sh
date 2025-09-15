#!/bin/bash

# Apache Airflow Startup Script
echo "🚀 Starting Apache Airflow..."

# Set environment variables
export AIRFLOW_UID=50000
export _AIRFLOW_WWW_USER_USERNAME=admin
export _AIRFLOW_WWW_USER_PASSWORD=admin

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first."
    exit 1
fi

# Check if ports are available
if lsof -Pi :8080 -sTCP:LISTEN -t >/dev/null ; then
    echo "⚠️  Port 8080 is already in use. Please stop the service using port 8080."
    exit 1
fi

# Create necessary directories if they don't exist
mkdir -p dags logs plugins config

echo "📁 Directories created/verified"

# Start Airflow services
echo "🐳 Starting Airflow with Docker Compose..."
docker-compose -f docker-compose-simple.yaml up -d

# Wait for services to be ready
echo "⏳ Waiting for Airflow services to be ready..."
sleep 30

# Check if services are running
if docker-compose -f docker-compose-simple.yaml ps | grep -q "Up"; then
    echo "✅ Airflow is starting up!"
    echo ""
    echo "🌐 Access the Airflow UI at: http://localhost:8080"
    echo "👤 Username: admin"
    echo "🔑 Password: admin"
    echo ""
    echo "📊 You can monitor the startup process with:"
    echo "   docker-compose -f docker-compose-simple.yaml logs -f"
    echo ""
    echo "🛑 To stop Airflow, run:"
    echo "   docker-compose -f docker-compose-simple.yaml down"
else
    echo "❌ Failed to start Airflow services"
    echo "Check the logs with: docker-compose -f docker-compose-simple.yaml logs"
    exit 1
fi
