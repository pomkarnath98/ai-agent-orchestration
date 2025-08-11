# ai-agent-orchestration

## Features
- Agent registry with capabilities & requirements
- Task queue for distributed execution (BullMQ + Redis)
- Workflow engine with DAG-based chaining of agents
- Result aggregation and caching
- Health monitoring with circuit breaker & retries
- GPU/CPU resource-based routing
- Horizontal scalability across multiple workers
- Real-time progress updates (WebSocket + REST fallback)
- Dynamic workflow branching based on intermediate results
- Cost-based agent selection
- Agent performance analytics

## Architecture
                    ┌────────────────────────────────────┐
                    │             API Service            │
                    │  - REST Endpoints                  │
                    │  - WebSocket Server                │
                    │  - Validation & Routing            │
                    └─────────────────┬──────────────────┘
                                      │
                                      ▼
                 ┌───────────────────────────────┐
                 │         PostgreSQL DB         │
                 │ Agents / Workflows / Tasks    │
                 │ Results / Metrics             │
                 └───────────────────────────────┘
                                      ▲
                                      │
                                      ▼
                 ┌───────────────────────────────┐
                 │          Redis Queue          │
                 │ (BullMQ - distributed jobs)   │
                 └───────────────────────────────┘
                                      │
                     ┌────────────────┴────────────────┐
                     ▼                                 ▼
         ┌──────────────────────┐           ┌──────────────────────┐
         │    Worker Service    │           │   Agent Simulator    │
         │ Executes DAG tasks   │           │ Mocks AI agents      │
         │ Retries, circuit     │           │ Sends heartbeats     │
         │ breaker, aggregation │           │ Processes workloads  │
         └──────────────────────┘           └──────────────────────┘

## Tech Stack
- Backend: Node.js + TypeScript
- Database: PostgreSQL
- Queue & Cache: Redis + BullMQ
- Real-time: WebSockets (Socket.IO)
- Deployment: Docker & Docker Compose

## Setup & Installation
### Clone Repo
```
git clone https://github.com/your-org/ai-agent-orchestrator.git
cd ai-agent-orchestrator
```

### Start Services
```
docker-compose up --build
```

This launches:
- API service on http://localhost:3000
- Redis on port 6379
- PostgreSQL on port 5432
- Worker service
- Agent simulator

### Seed Example Agents
```
curl -X POST http://localhost:3000/agents/register \
  -H "Content-Type: application/json" \
  -d '{
    "name": "vision-agent",
    "capabilities": ["image-analysis"],
    "requirements": {"gpu": true, "memory": "4GB"}
  }'
```

## API Documentation
### POST /agents/register
Register a new AI agent with capabilities.
```
{
  "name": "vision-agent",
  "capabilities": ["image-analysis"],
  "requirements": { "gpu": true, "memory": "4GB" }
}
```
### GET /agents/health
Returns current status, uptime, last heartbeat, failure rate.
```
[
  {
    "id": "agent-123",
    "name": "vision-agent",
    "status": "healthy",
    "lastHeartbeat": "2025-08-11T07:21:00Z",
    "successRate": 0.98
  }
]

```
### POST /workflow/create
Define a DAG workflow.
```
{
  "name": "classroom-analysis",
  "steps": [
    { "id": "step1", "agent": "vision-agent", "next": ["step2"] },
    { "id": "step2", "agent": "context-agent", "next": ["step3"] },
    { "id": "step3", "agent": "planning-agent", "next": ["step4"] },
    { "id": "step4", "agent": "review-agent", "next": [] }
  ]
}
```
### POST /task/submit
Submit a task to start processing.
```
{
  "workflowId": "workflow-abc123",
  "input": { "imageUrl": "https://..." }
}
```
### GET /task/:id/status
Returns task progress & results.
```
{
  "status": "completed",
  "progress": 100,
  "results": {
    "vision-agent": { "detectedObjects": [...] },
    "context-agent": { "subject": "Math" },
    "planning-agent": { "lessonPlan": "..." },
    "review-agent": { "approved": true }
  }
}
```
## Workflow Example
Teacher asks: “Analyze this classroom photo and create a lesson plan.”

Flow:
1. Vision Agent → Detect whiteboard text & student positions
2. Context Agent → Identify subject (Math, Science, etc.)
3. Planning Agent → Generate lesson plan based on subject & context
4. Review Agent → Validate against curriculum standards

## Scaling & Production Considerations
- Horizontal scaling: Multiple worker processes can be deployed; Redis handles queue distribution.
- Circuit breakers: Automatically disable failing agents temporarily.
- Cost optimization: Routes tasks to the cheapest available capable agent.
- GPU allocation: Capabilities & requirements ensure GPU-bound tasks are routed correctly.

## Monitoring & Analytics
- Agent performance metrics stored in Postgres (avg runtime, success rate).
- Task metrics available via `/agents/health` and `/task/:id/status`.

## Future Scope
- **Prometheus** integration for centralized monitoring.
