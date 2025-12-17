# 🏗️ TECHNICAL ARCHITECTURE DOCUMENT

## System Design Overview

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                     REAL-TIME ANALYTICS SYSTEM                      │
└─────────────────────────────────────────────────────────────────────┘

┌──────────────────┐
│  Shopping Data   │
│  (CSV File)      │ ──► 166 customer purchase records
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  Data Producer   │ ──► Streams events at 0.5s intervals
│  (Thread 1)      │     Adds timestamps & event IDs
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Kafka Simulator  │ ──► In-memory queue-based messaging
│ (Event Bus)      │     Topic: "shopping-events"
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Stream Processor │ ──► Consumes events in real-time
│  (Thread 2)      │     Applies transformations
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Analytics Engine │ ──► Incremental aggregations
│ (Real-time Comp) │     Sliding window metrics
└────────┬─────────┘
         │
         ├─────────────────────┐
         ▼                     ▼
┌──────────────────┐   ┌──────────────────┐
│ BigQuery Storage │   │  Web Dashboard   │
│ (Thread 3)       │   │  (Flask Server)  │
│ Batch: 10s       │   │  Refresh: 2s     │
└──────────────────┘   └──────────────────┘
                               │
                               ▼
                       ┌──────────────────┐
                       │   Web Browser    │
                       │  (User Access)   │
                       └──────────────────┘
```

## Component Architecture

### 1. Data Producer Layer

**Class**: `ShoppingDataProducer`

**Responsibilities**:
- Load CSV data into memory
- Stream records sequentially
- Add metadata (timestamp, event_id)
- Publish to Kafka topic

**Threading Model**:
```python
Thread(target=stream_loop, daemon=True)
```

**Key Methods**:
```python
load_data()           # Reads CSV using pandas
start_streaming()     # Begins event production
stop_streaming()      # Graceful shutdown
```

**Configuration**:
- Stream delay: 0.5 seconds (configurable)
- Runs in background daemon thread
- Auto-stops after last record

### 2. Messaging Layer

**Class**: `KafkaSimulator`

**Design Pattern**: Publisher-Subscriber

**Data Structures**:
```python
topics: defaultdict(Queue)           # Topic → Message queue
subscribers: defaultdict(list)       # Topic → Callback functions
```

**Message Flow**:
```
Producer → produce() → Queue.put() → Notify subscribers → consume()
```

**Advantages**:
- Decoupled components
- Asynchronous messaging
- Multiple subscribers supported
- Thread-safe operations

### 3. Stream Processing Layer

**Class**: `StreamProcessor`

**Processing Model**: Event-driven micro-batching

**Workflow**:
```
1. Subscribe to "shopping-events" topic
2. Register callback: process_event()
3. Deserialize JSON event
4. Update analytics engine
5. Handle errors gracefully
```

**Error Handling**:
```python
try:
    event = json.loads(message)
    self.analytics.update(event)
except Exception as e:
    logger.error(f"Error: {e}")  # Log but don't crash
```

### 4. Analytics Engine

**Class**: `Analytics`

**Computation Strategy**: Incremental Aggregation

#### Data Structures

**1. Aggregated Metrics** (Running totals):
```python
total_sales: float              # Σ(purchase_amount)
total_transactions: int         # Count(*)
category_sales: dict            # GROUP BY category
payment_method_counts: dict     # GROUP BY payment_method
location_sales: dict            # GROUP BY location
season_sales: dict              # GROUP BY season
```

**2. Sliding Window Metrics** (Recent trends):
```python
recent_sales: deque(maxlen=100)      # Last 100 sales
recent_ratings: deque(maxlen=100)    # Last 100 ratings
```

**3. Time Series Data**:
```python
sales_over_time: list[dict]     # [(time, sales, count), ...]
```

#### Aggregation Algorithms

**Average Computation**:
```
Running Average = Total / Count
Window Average = sum(deque) / len(deque)
```

**Top-N Products**:
```python
sorted(product_counts.items(), key=lambda x: x[1], reverse=True)[:5]
```

**Age Grouping**:
```
18-24, 25-34, 35-44, 45-54, 55-64, 65+
```

### 5. Storage Layer

**Class**: `BigQuerySimulator`

**Storage Pattern**: Periodic batch writes

**Batch Schedule**:
```python
Thread(target=storage_loop, daemon=True)
while True:
    time.sleep(10)  # Every 10 seconds
    store_analytics_snapshot()
```

**Data Retention**:
- Stores last 100 snapshots
- FIFO eviction policy
- Queryable interface

**Storage Format**:
```json
{
  "timestamp": "2025-11-12T10:30:45.123456",
  "data": {
    "overall": {...},
    "category_sales": {...},
    ...
  }
}
```

### 6. Web Dashboard Layer

**Class**: `Dashboard`

**Framework**: Flask + Chart.js

**Architecture**:
```
Flask App (Backend)
    ├── Route: /            → HTML template
    ├── Route: /api/analytics → JSON data
    └── CORS enabled

Chart.js (Frontend)
    ├── 6 interactive charts
    ├── Auto-refresh: 2s
    └── Responsive design
```

**API Response Schema**:
```typescript
{
  overall: {
    total_sales: number,
    total_transactions: number,
    average_sale: number,
    average_rating: number
  },
  recent_window: {
    average_sale: number,
    average_rating: number,
    window_size: number
  },
  category_sales: Record<string, number>,
  payment_methods: Record<string, number>,
  season_sales: Record<string, number>,
  gender_distribution: Record<string, number>,
  age_groups: Record<string, number>,
  top_products: Array<{product: string, count: number}>,
  top_locations: Array<{location: string, sales: number}>,
  discount_impact: {
    with_discount: number,
    without_discount: number
  },
  time_series: Array<{time: string, sales: number, transactions: number}>
}
```

## Threading Model

```
Main Thread
    │
    ├─► Producer Thread (daemon)
    │   └─► Streams CSV data
    │
    ├─► Storage Thread (daemon)
    │   └─► Periodic BigQuery writes
    │
    └─► Flask Server Thread
        └─► HTTP requests

Callback Threads
    └─► Stream Processor callbacks
        └─► Update analytics
```

**Thread Safety**:
- No shared mutable state between threads
- Queue.put() and Queue.get() are thread-safe
- Analytics updates are atomic operations

## Data Flow Diagram

```
CSV Record
    │
    ├─► Add timestamp
    ├─► Add event_id
    └─► Serialize to JSON
         │
         ▼
    Kafka Queue
         │
         ▼
    Deserialize JSON
         │
         ├─► Parse fields
         ├─► Type conversion
         └─► Validate data
              │
              ▼
    Analytics Update
         │
         ├─► Update totals
         ├─► Update distributions
         ├─► Update windows
         └─► Update time series
              │
              ├─────────────────┐
              ▼                 ▼
    Store to BigQuery    Expose via API
              │                 │
              ▼                 ▼
        Historical Data    Live Dashboard
```

## Performance Optimizations

### 1. Data Structures
```python
defaultdict       # O(1) lookups, auto-initialization
deque(maxlen=N)   # O(1) append, automatic eviction
```

### 2. Incremental Computation
```python
# Instead of recalculating from scratch:
total = total + new_value  # O(1)
avg = total / count        # O(1)
```

### 3. Memory Management
```python
# Limit window size
recent_sales = deque(maxlen=100)

# Limit time series
if len(time_series) > 50:
    time_series.pop(0)
```

### 4. Asynchronous Processing
```python
# Non-blocking event production
threading.Thread(target=stream_loop, daemon=True)

# Non-blocking storage
threading.Thread(target=storage_loop, daemon=True)
```

## Scalability Considerations

### Current Limitations
- In-memory only (lost on restart)
- Single-process (can't scale horizontally)
- File-based input (not streaming source)

### Production Upgrades

**For Large Scale**:
```
Replace:
    KafkaSimulator → Apache Kafka cluster
    BigQuerySimulator → Google BigQuery
    ShoppingDataProducer → Real-time event source
    
Add:
    Redis for caching
    Load balancer for dashboard
    Kubernetes for orchestration
    Monitoring (Prometheus, Grafana)
```

**For High Throughput**:
```python
# Batch processing
events = consume_batch(size=100)
for event in events:
    process(event)

# Parallel processing
with ThreadPoolExecutor(max_workers=4) as executor:
    executor.map(process_event, events)
```

## Error Handling Strategy

### Levels of Error Handling

**1. Component Level**:
```python
try:
    risky_operation()
except SpecificError as e:
    logger.error(f"Handled: {e}")
    fallback_action()
```

**2. Application Level**:
```python
if __name__ == '__main__':
    try:
        app = StreamingAnalyticsApp()
        app.start()
    except Exception as e:
        logger.error(f"Fatal: {e}", exc_info=True)
```

**3. Graceful Degradation**:
```python
# If BigQuery fails, continue processing
# If chart fails, show fallback UI
# If producer fails, retry logic
```

## Monitoring & Logging

### Log Levels
```python
logger.info()   # System events
logger.error()  # Recoverable errors
logger.debug()  # Detailed diagnostics (optional)
```

### Key Metrics Logged
- Records streamed count
- Processing errors
- Component initialization
- System shutdown

### Production Monitoring (Future)
- Event throughput (events/sec)
- Processing latency (ms)
- Error rate (%)
- Dashboard response time (ms)
- Memory usage (MB)
- CPU utilization (%)

## Security Considerations

### Current Implementation
- Local only (localhost)
- No authentication
- No encryption

### Production Enhancements
```python
# Add authentication
@app.route('/api/analytics')
@require_auth
def get_analytics():
    ...

# Add HTTPS
app.run(ssl_context='adhoc')

# Add rate limiting
from flask_limiter import Limiter

# Add input validation
from jsonschema import validate
```

## Testing Strategy

### Unit Tests (Recommended)
```python
def test_analytics_update():
    analytics = Analytics()
    event = {'Purchase Amount (USD)': 100, ...}
    analytics.update(event)
    assert analytics.total_sales == 100

def test_kafka_produce_consume():
    kafka = KafkaSimulator()
    kafka.produce('test', 'message')
    assert kafka.consume('test') == 'message'
```

### Integration Tests
```python
def test_end_to_end():
    # Start system
    # Stream 10 records
    # Verify dashboard API response
    # Check data accuracy
```

### Load Tests
```python
# Stream 10,000 records
# Measure: latency, memory, CPU
# Ensure: no crashes, accurate results
```

## Configuration Management

### Current: In-Code Config
```python
class Config:
    CSV_FILE = 'shopping_trends.csv'
    STREAM_DELAY = 0.5
    PORT = 5000
```

### Production: Environment Variables
```python
import os

class Config:
    CSV_FILE = os.getenv('CSV_FILE', 'data.csv')
    STREAM_DELAY = float(os.getenv('STREAM_DELAY', 0.5))
    PORT = int(os.getenv('PORT', 5000))
```

### Production: Config File
```yaml
# config.yaml
streaming:
  delay: 0.5
  batch_size: 10
  
storage:
  interval: 10
  retention: 100
  
dashboard:
  port: 5000
  refresh: 2
```

## Deployment Architecture

### Local Deployment (Current)
```
Single Machine
    ├── Python Process
    │   ├── Producer Thread
    │   ├── Storage Thread
    │   └── Flask Server
    └── Web Browser
```

### Cloud Deployment (Future)
```
Load Balancer
    │
    ├─► Web Server 1 (Dashboard)
    ├─► Web Server 2 (Dashboard)
    └─► Web Server 3 (Dashboard)
         │
         ▼
    Kafka Cluster
         │
         ▼
    Stream Processing Cluster
         │
         ├─► Worker 1
         ├─► Worker 2
         └─► Worker 3
              │
              ▼
         BigQuery
              │
              ▼
         Redis Cache
              │
              ▼
         Dashboard API
```

## Technology Stack Summary

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Language | Python 3.8+ | Core implementation |
| Data Processing | Pandas | CSV loading, data manipulation |
| Web Framework | Flask 3.0+ | HTTP server, REST API |
| CORS | Flask-CORS | Cross-origin requests |
| Frontend | HTML5 + CSS3 | Dashboard UI |
| Charting | Chart.js 3.9 | Data visualization |
| Threading | Python threading | Concurrent execution |
| Logging | Python logging | System monitoring |
| Data Structures | Collections (deque, defaultdict) | Efficient storage |
| Serialization | JSON | Message format |

## Code Quality Metrics

✅ **Lines of Code**: ~900 (including comments)
✅ **Classes**: 6 (well-separated concerns)
✅ **Functions**: 25+ (modular design)
✅ **Comments**: Comprehensive (docstrings + inline)
✅ **Error Handling**: Try-except blocks throughout
✅ **Logging**: Structured, informative messages
✅ **Threading**: Safe, daemon threads
✅ **Type Hints**: Clear parameter types
✅ **PEP 8**: Standard Python formatting

---

**Document Version**: 1.0
**Last Updated**: November 12, 2025
**Authors**: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
