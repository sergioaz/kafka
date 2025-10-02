#!/usr/bin/env pwsh
# PowerShell script for managing Kafka Docker environment

param(
    [Parameter(Position=0)]
    [ValidateSet("start", "stop", "restart", "status", "logs", "clean", "topics", "ui")]
    [string]$Action = "help"
)

function Show-Help {
    Write-Host "Kafka Docker Management Script" -ForegroundColor Green
    Write-Host "=============================" -ForegroundColor Green
    Write-Host ""
    Write-Host "Usage: .\docker-kafka.ps1 [ACTION]" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Actions:" -ForegroundColor Cyan
    Write-Host "  start     - Start Kafka cluster (Zookeeper + Kafka + UI)"
    Write-Host "  stop      - Stop all services"
    Write-Host "  restart   - Restart all services"
    Write-Host "  status    - Show status of services"
    Write-Host "  logs      - Show logs from all services"
    Write-Host "  clean     - Stop services and remove volumes"
    Write-Host "  topics    - List all topics"
    Write-Host "  ui        - Open Kafka UI in browser"
    Write-Host ""
    Write-Host "Examples:" -ForegroundColor Magenta
    Write-Host "  .\docker-kafka.ps1 start"
    Write-Host "  .\docker-kafka.ps1 logs"
    Write-Host "  .\docker-kafka.ps1 topics"
}

function Start-KafkaCluster {
    Write-Host "Starting Kafka cluster..." -ForegroundColor Green
    docker-compose up -d
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host ""
        Write-Host "✅ Kafka cluster started successfully!" -ForegroundColor Green
        Write-Host ""
        Write-Host "Services:" -ForegroundColor Cyan
        Write-Host "  📊 Kafka UI: http://localhost:8080"
        Write-Host "  🔌 Kafka Broker: localhost:9092"
        Write-Host "  🐘 Zookeeper: localhost:2181"
        Write-Host ""
        Write-Host "Waiting for services to be ready..." -ForegroundColor Yellow
        Start-Sleep -Seconds 10
        docker-compose ps
    } else {
        Write-Host "❌ Failed to start Kafka cluster" -ForegroundColor Red
    }
}

function Stop-KafkaCluster {
    Write-Host "Stopping Kafka cluster..." -ForegroundColor Yellow
    docker-compose down
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✅ Kafka cluster stopped successfully!" -ForegroundColor Green
    } else {
        Write-Host "❌ Failed to stop Kafka cluster" -ForegroundColor Red
    }
}

function Restart-KafkaCluster {
    Write-Host "Restarting Kafka cluster..." -ForegroundColor Yellow
    docker-compose restart
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✅ Kafka cluster restarted successfully!" -ForegroundColor Green
        Start-Sleep -Seconds 5
        docker-compose ps
    } else {
        Write-Host "❌ Failed to restart Kafka cluster" -ForegroundColor Red
    }
}

function Show-Status {
    Write-Host "Kafka Cluster Status:" -ForegroundColor Cyan
    docker-compose ps
    Write-Host ""
    
    # Check if Kafka is responding
    Write-Host "Testing Kafka connection..." -ForegroundColor Yellow
    $kafkaTest = docker exec kafka-broker kafka-broker-api-versions --bootstrap-server localhost:9092 2>$null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "✅ Kafka broker is responding" -ForegroundColor Green
    } else {
        Write-Host "❌ Kafka broker is not responding" -ForegroundColor Red
    }
}

function Show-Logs {
    Write-Host "Showing logs from all services (Ctrl+C to exit)..." -ForegroundColor Cyan
    docker-compose logs -f
}

function Clean-Environment {
    Write-Host "⚠️  This will stop all services and remove all data!" -ForegroundColor Red
    $confirm = Read-Host "Are you sure? (y/N)"
    
    if ($confirm -eq 'y' -or $confirm -eq 'Y') {
        Write-Host "Cleaning Kafka environment..." -ForegroundColor Yellow
        docker-compose down -v --remove-orphans
        docker system prune -f
        Write-Host "✅ Environment cleaned!" -ForegroundColor Green
    } else {
        Write-Host "Operation cancelled." -ForegroundColor Yellow
    }
}

function List-Topics {
    Write-Host "Kafka Topics:" -ForegroundColor Cyan
    $topicList = docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list 2>$null
    
    if ($LASTEXITCODE -eq 0) {
        if ($topicList) {
            $topicList
            Write-Host ""
            Write-Host "Total topics: $($topicList.Count)" -ForegroundColor Green
        } else {
            Write-Host "No topics found." -ForegroundColor Yellow
        }
    } else {
        Write-Host "❌ Could not connect to Kafka. Is the cluster running?" -ForegroundColor Red
    }
}

function Open-KafkaUI {
    Write-Host "Opening Kafka UI..." -ForegroundColor Cyan
    Start-Process "http://localhost:8080"
}

# Main execution
switch ($Action.ToLower()) {
    "start" { Start-KafkaCluster }
    "stop" { Stop-KafkaCluster }
    "restart" { Restart-KafkaCluster }
    "status" { Show-Status }
    "logs" { Show-Logs }
    "clean" { Clean-Environment }
    "topics" { List-Topics }
    "ui" { Open-KafkaUI }
    default { Show-Help }
}