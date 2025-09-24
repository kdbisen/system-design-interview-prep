# 16. Event Sourcing System (Bonus)

## Problem Statement

Design an event sourcing system that can:
- Store all changes as events in an event store
- Replay events to reconstruct current state
- Support event versioning and schema evolution
- Provide event streaming and real-time processing
- Handle event snapshots for performance optimization
- Support event projections and read models

## Requirements

### Functional Requirements
- Store events in an immutable event store
- Replay events to rebuild application state
- Support event versioning and migration
- Provide event streaming capabilities
- Create and maintain event snapshots
- Support multiple read models and projections

### Non-Functional Requirements
- Handle 1M+ events per second
- Sub-second event processing latency
- 99.9% availability
- Support 7+ years of event retention
- Horizontal scaling capability

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Service 1 │    │   Service 2 │    │   Service N │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌─────────────┐
                    │  Event      │
                    │  Store      │
                    │  (Database) │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Event        │  │  Event       │  │  Event       │
│  Stream 1     │  │  Stream 2    │  │  Stream N    │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Event       │
                    │  Processor   │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Read Model  │  │  Read Model     │  │  Read Model  │
│  1           │  │  2              │  │  N           │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Implementation

### Event Sourcing Service

```java
package com.eventsourcing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

// Entity Classes
@Entity
@Table(name = "event_store")
@EntityListeners(AuditingEntityListener.class)
public class EventStore {
    @Id
    private String id;
    
    private String aggregateId;
    private String aggregateType;
    private String eventType;
    private String eventData; // JSON string
    private int eventVersion;
    private long sequenceNumber;
    private String correlationId;
    private String causationId;
    private String metadata; // JSON string
    
    @CreatedDate
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public EventStore() {}
    
    public EventStore(String id, String aggregateId, String aggregateType, String eventType, String eventData, int eventVersion) {
        this.id = id;
        this.aggregateId = aggregateId;
        this.aggregateType = aggregateType;
        this.eventType = eventType;
        this.eventData = eventData;
        this.eventVersion = eventVersion;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getAggregateId() { return aggregateId; }
    public void setAggregateId(String aggregateId) { this.aggregateId = aggregateId; }
    
    public String getAggregateType() { return aggregateType; }
    public void setAggregateType(String aggregateType) { this.aggregateType = aggregateType; }
    
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    
    public String getEventData() { return eventData; }
    public void setEventData(String eventData) { this.eventData = eventData; }
    
    public int getEventVersion() { return eventVersion; }
    public void setEventVersion(int eventVersion) { this.eventVersion = eventVersion; }
    
    public long getSequenceNumber() { return sequenceNumber; }
    public void setSequenceNumber(long sequenceNumber) { this.sequenceNumber = sequenceNumber; }
    
    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }
    
    public String getCausationId() { return causationId; }
    public void setCausationId(String causationId) { this.causationId = causationId; }
    
    public String getMetadata() { return metadata; }
    public void setMetadata(String metadata) { this.metadata = metadata; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

@Entity
@Table(name = "event_snapshots")
@EntityListeners(AuditingEntityListener.class)
public class EventSnapshot {
    @Id
    private String id;
    
    private String aggregateId;
    private String aggregateType;
    private String snapshotData; // JSON string
    private int snapshotVersion;
    private long sequenceNumber;
    
    @CreatedDate
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public EventSnapshot() {}
    
    public EventSnapshot(String id, String aggregateId, String aggregateType, String snapshotData, int snapshotVersion, long sequenceNumber) {
        this.id = id;
        this.aggregateId = aggregateId;
        this.aggregateType = aggregateType;
        this.snapshotData = snapshotData;
        this.snapshotVersion = snapshotVersion;
        this.sequenceNumber = sequenceNumber;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getAggregateId() { return aggregateId; }
    public void setAggregateId(String aggregateId) { this.aggregateId = aggregateId; }
    
    public String getAggregateType() { return aggregateType; }
    public void setAggregateType(String aggregateType) { this.aggregateType = aggregateType; }
    
    public String getSnapshotData() { return snapshotData; }
    public void setSnapshotData(String snapshotData) { this.snapshotData = snapshotData; }
    
    public int getSnapshotVersion() { return snapshotVersion; }
    public void setSnapshotVersion(int snapshotVersion) { this.snapshotVersion = snapshotVersion; }
    
    public long getSequenceNumber() { return sequenceNumber; }
    public void setSequenceNumber(long sequenceNumber) { this.sequenceNumber = sequenceNumber; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

@Entity
@Table(name = "event_projections")
@EntityListeners(AuditingEntityListener.class)
public class EventProjection {
    @Id
    private String id;
    
    private String projectionName;
    private String aggregateType;
    private String projectionData; // JSON string
    private long lastProcessedSequence;
    private String status; // 'active', 'paused', 'error'
    private String errorMessage;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public EventProjection() {}
    
    public EventProjection(String id, String projectionName, String aggregateType) {
        this.id = id;
        this.projectionName = projectionName;
        this.aggregateType = aggregateType;
        this.status = "active";
        this.lastProcessedSequence = 0;
        this.createdAt = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getProjectionName() { return projectionName; }
    public void setProjectionName(String projectionName) { this.projectionName = projectionName; }
    
    public String getAggregateType() { return aggregateType; }
    public void setAggregateType(String aggregateType) { this.aggregateType = aggregateType; }
    
    public String getProjectionData() { return projectionData; }
    public void setProjectionData(String projectionData) { this.projectionData = projectionData; }
    
    public long getLastProcessedSequence() { return lastProcessedSequence; }
    public void setLastProcessedSequence(long lastProcessedSequence) { this.lastProcessedSequence = lastProcessedSequence; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

// Service Classes
@Service
public class EventStoreService {
    
    @Autowired
    private EventStoreRepository eventStoreRepository;
    
    @Autowired
    private EventSnapshotRepository snapshotRepository;
    
    @Autowired
    private KafkaTemplate<String, EventStore> kafkaTemplate;
    
    private final AtomicLong sequenceCounter = new AtomicLong(0);
    
    public EventStore appendEvent(String aggregateId, String aggregateType, String eventType, String eventData, int eventVersion) {
        EventStore event = new EventStore();
        event.setId(UUID.randomUUID().toString());
        event.setAggregateId(aggregateId);
        event.setAggregateType(aggregateType);
        event.setEventType(eventType);
        event.setEventData(eventData);
        event.setEventVersion(eventVersion);
        event.setSequenceNumber(sequenceCounter.incrementAndGet());
        event.setTimestamp(LocalDateTime.now());
        
        EventStore savedEvent = eventStoreRepository.save(event);
        
        // Publish to Kafka for real-time processing
        kafkaTemplate.send("events", savedEvent);
        
        return savedEvent;
    }
    
    public List<EventStore> getEvents(String aggregateId) {
        return eventStoreRepository.findByAggregateIdOrderBySequenceNumberAsc(aggregateId);
    }
    
    public List<EventStore> getEvents(String aggregateId, long fromSequenceNumber) {
        return eventStoreRepository.findByAggregateIdAndSequenceNumberGreaterThanOrderBySequenceNumberAsc(aggregateId, fromSequenceNumber);
    }
    
    public List<EventStore> getEventsByType(String eventType) {
        return eventStoreRepository.findByEventTypeOrderBySequenceNumberAsc(eventType);
    }
    
    public List<EventStore> getEventsByAggregateType(String aggregateType) {
        return eventStoreRepository.findByAggregateTypeOrderBySequenceNumberAsc(aggregateType);
    }
    
    public EventStore getEventBySequenceNumber(long sequenceNumber) {
        return eventStoreRepository.findBySequenceNumber(sequenceNumber);
    }
    
    public List<EventStore> getEventsInRange(long fromSequenceNumber, long toSequenceNumber) {
        return eventStoreRepository.findBySequenceNumberBetweenOrderBySequenceNumberAsc(fromSequenceNumber, toSequenceNumber);
    }
    
    public void createSnapshot(String aggregateId, String aggregateType, String snapshotData, int snapshotVersion, long sequenceNumber) {
        EventSnapshot snapshot = new EventSnapshot();
        snapshot.setId(UUID.randomUUID().toString());
        snapshot.setAggregateId(aggregateId);
        snapshot.setAggregateType(aggregateType);
        snapshot.setSnapshotData(snapshotData);
        snapshot.setSnapshotVersion(snapshotVersion);
        snapshot.setSequenceNumber(sequenceNumber);
        
        snapshotRepository.save(snapshot);
    }
    
    public EventSnapshot getLatestSnapshot(String aggregateId) {
        return snapshotRepository.findByAggregateIdOrderBySequenceNumberDesc(aggregateId).stream().findFirst().orElse(null);
    }
    
    public List<EventStore> getEventsAfterSnapshot(String aggregateId, long snapshotSequenceNumber) {
        return eventStoreRepository.findByAggregateIdAndSequenceNumberGreaterThanOrderBySequenceNumberAsc(aggregateId, snapshotSequenceNumber);
    }
}

@Service
public class EventProjectionService {
    
    @Autowired
    private EventProjectionRepository projectionRepository;
    
    @Autowired
    private EventStoreRepository eventStoreRepository;
    
    @Autowired
    private Map<String, EventHandler> eventHandlers;
    
    @KafkaListener(topics = "events", groupId = "event-projections")
    public void processEvent(EventStore event) {
        List<EventProjection> projections = projectionRepository.findByAggregateTypeAndStatus(event.getAggregateType(), "active");
        
        for (EventProjection projection : projections) {
            try {
                processEventForProjection(event, projection);
            } catch (Exception e) {
                projection.setStatus("error");
                projection.setErrorMessage(e.getMessage());
                projectionRepository.save(projection);
            }
        }
    }
    
    private void processEventForProjection(EventStore event, EventProjection projection) {
        if (event.getSequenceNumber() <= projection.getLastProcessedSequence()) {
            return; // Already processed
        }
        
        EventHandler handler = eventHandlers.get(projection.getProjectionName());
        if (handler == null) {
            throw new RuntimeException("No handler found for projection: " + projection.getProjectionName());
        }
        
        // Process event
        String updatedProjectionData = handler.handleEvent(event, projection.getProjectionData());
        
        // Update projection
        projection.setProjectionData(updatedProjectionData);
        projection.setLastProcessedSequence(event.getSequenceNumber());
        projection.setUpdatedAt(LocalDateTime.now());
        
        projectionRepository.save(projection);
    }
    
    public EventProjection createProjection(String projectionName, String aggregateType) {
        EventProjection projection = new EventProjection();
        projection.setId(UUID.randomUUID().toString());
        projection.setProjectionName(projectionName);
        projection.setAggregateType(aggregateType);
        projection.setStatus("active");
        projection.setLastProcessedSequence(0);
        
        return projectionRepository.save(projection);
    }
    
    public void rebuildProjection(String projectionId) {
        EventProjection projection = projectionRepository.findById(projectionId)
            .orElseThrow(() -> new RuntimeException("Projection not found"));
        
        // Reset projection
        projection.setLastProcessedSequence(0);
        projection.setStatus("active");
        projection.setErrorMessage(null);
        projectionRepository.save(projection);
        
        // Replay all events
        List<EventStore> events = eventStoreRepository.findByAggregateTypeOrderBySequenceNumberAsc(projection.getAggregateType());
        
        for (EventStore event : events) {
            processEventForProjection(event, projection);
        }
    }
    
    public void pauseProjection(String projectionId) {
        EventProjection projection = projectionRepository.findById(projectionId)
            .orElseThrow(() -> new RuntimeException("Projection not found"));
        
        projection.setStatus("paused");
        projectionRepository.save(projection);
    }
    
    public void resumeProjection(String projectionId) {
        EventProjection projection = projectionRepository.findById(projectionId)
            .orElseThrow(() -> new RuntimeException("Projection not found"));
        
        projection.setStatus("active");
        projectionRepository.save(projection);
    }
}

// Event Handlers
public interface EventHandler {
    String handleEvent(EventStore event, String currentProjectionData);
}

@Component("user-profile")
public class UserProfileEventHandler implements EventHandler {
    
    @Override
    public String handleEvent(EventStore event, String currentProjectionData) {
        Map<String, Object> projection = parseJson(currentProjectionData);
        if (projection == null) {
            projection = new HashMap<>();
        }
        
        Map<String, Object> eventData = parseJson(event.getEventData());
        
        switch (event.getEventType()) {
            case "UserCreated":
                projection.put("userId", eventData.get("userId"));
                projection.put("email", eventData.get("email"));
                projection.put("name", eventData.get("name"));
                projection.put("createdAt", event.getTimestamp());
                break;
                
            case "UserUpdated":
                if (eventData.containsKey("email")) {
                    projection.put("email", eventData.get("email"));
                }
                if (eventData.containsKey("name")) {
                    projection.put("name", eventData.get("name"));
                }
                projection.put("updatedAt", event.getTimestamp());
                break;
                
            case "UserDeleted":
                projection.put("deleted", true);
                projection.put("deletedAt", event.getTimestamp());
                break;
        }
        
        return toJson(projection);
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
    
    private String toJson(Map<String, Object> data) {
        // Simplified JSON serialization - in real implementation use Jackson or Gson
        return "{}";
    }
}

@Component("order-summary")
public class OrderSummaryEventHandler implements EventHandler {
    
    @Override
    public String handleEvent(EventStore event, String currentProjectionData) {
        Map<String, Object> projection = parseJson(currentProjectionData);
        if (projection == null) {
            projection = new HashMap<>();
        }
        
        Map<String, Object> eventData = parseJson(event.getEventData());
        
        switch (event.getEventType()) {
            case "OrderCreated":
                projection.put("orderId", eventData.get("orderId"));
                projection.put("customerId", eventData.get("customerId"));
                projection.put("totalAmount", eventData.get("totalAmount"));
                projection.put("status", "created");
                projection.put("createdAt", event.getTimestamp());
                break;
                
            case "OrderPaid":
                projection.put("status", "paid");
                projection.put("paidAt", event.getTimestamp());
                break;
                
            case "OrderShipped":
                projection.put("status", "shipped");
                projection.put("shippedAt", event.getTimestamp());
                break;
                
            case "OrderDelivered":
                projection.put("status", "delivered");
                projection.put("deliveredAt", event.getTimestamp());
                break;
                
            case "OrderCancelled":
                projection.put("status", "cancelled");
                projection.put("cancelledAt", event.getTimestamp());
                break;
        }
        
        return toJson(projection);
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
    
    private String toJson(Map<String, Object> data) {
        // Simplified JSON serialization - in real implementation use Jackson or Gson
        return "{}";
    }
}

@Service
public class AggregateService {
    
    @Autowired
    private EventStoreService eventStoreService;
    
    @Autowired
    private Map<String, AggregateFactory> aggregateFactories;
    
    public <T> T getAggregate(String aggregateId, String aggregateType, Class<T> aggregateClass) {
        // Get latest snapshot
        EventSnapshot snapshot = eventStoreService.getLatestSnapshot(aggregateId);
        
        T aggregate;
        if (snapshot != null) {
            // Rebuild from snapshot
            aggregate = rebuildFromSnapshot(snapshot, aggregateClass);
            
            // Apply events after snapshot
            List<EventStore> events = eventStoreService.getEventsAfterSnapshot(aggregateId, snapshot.getSequenceNumber());
            aggregate = applyEvents(aggregate, events);
        } else {
            // Rebuild from all events
            List<EventStore> events = eventStoreService.getEvents(aggregateId);
            aggregate = rebuildFromEvents(events, aggregateClass);
        }
        
        return aggregate;
    }
    
    public <T> T rebuildFromSnapshot(EventSnapshot snapshot, Class<T> aggregateClass) {
        // In real implementation, deserialize snapshot data to aggregate
        // This is a simplified implementation
        return null;
    }
    
    public <T> T rebuildFromEvents(List<EventStore> events, Class<T> aggregateClass) {
        // In real implementation, create aggregate and apply events
        // This is a simplified implementation
        return null;
    }
    
    public <T> T applyEvents(T aggregate, List<EventStore> events) {
        // In real implementation, apply events to aggregate
        // This is a simplified implementation
        return aggregate;
    }
}

// Repository Interfaces
@Repository
public interface EventStoreRepository extends JpaRepository<EventStore, String> {
    List<EventStore> findByAggregateIdOrderBySequenceNumberAsc(String aggregateId);
    List<EventStore> findByAggregateIdAndSequenceNumberGreaterThanOrderBySequenceNumberAsc(String aggregateId, long sequenceNumber);
    List<EventStore> findByEventTypeOrderBySequenceNumberAsc(String eventType);
    List<EventStore> findByAggregateTypeOrderBySequenceNumberAsc(String aggregateType);
    EventStore findBySequenceNumber(long sequenceNumber);
    List<EventStore> findBySequenceNumberBetweenOrderBySequenceNumberAsc(long fromSequenceNumber, long toSequenceNumber);
}

@Repository
public interface EventSnapshotRepository extends JpaRepository<EventSnapshot, String> {
    List<EventSnapshot> findByAggregateIdOrderBySequenceNumberDesc(String aggregateId);
}

@Repository
public interface EventProjectionRepository extends JpaRepository<EventProjection, String> {
    List<EventProjection> findByAggregateTypeAndStatus(String aggregateType, String status);
}

// REST Controller
@RestController
@RequestMapping("/api/v1/events")
public class EventController {
    
    @Autowired
    private EventStoreService eventStoreService;
    
    @Autowired
    private EventProjectionService projectionService;
    
    @PostMapping("/append")
    public EventStore appendEvent(@RequestBody Map<String, Object> request) {
        String aggregateId = (String) request.get("aggregate_id");
        String aggregateType = (String) request.get("aggregate_type");
        String eventType = (String) request.get("event_type");
        String eventData = (String) request.get("event_data");
        int eventVersion = ((Number) request.getOrDefault("event_version", 1)).intValue();
        
        return eventStoreService.appendEvent(aggregateId, aggregateType, eventType, eventData, eventVersion);
    }
    
    @GetMapping("/aggregate/{aggregateId}")
    public List<EventStore> getAggregateEvents(@PathVariable String aggregateId) {
        return eventStoreService.getEvents(aggregateId);
    }
    
    @GetMapping("/aggregate/{aggregateId}/from/{sequenceNumber}")
    public List<EventStore> getAggregateEventsFrom(@PathVariable String aggregateId, @PathVariable long sequenceNumber) {
        return eventStoreService.getEvents(aggregateId, sequenceNumber);
    }
    
    @GetMapping("/type/{eventType}")
    public List<EventStore> getEventsByType(@PathVariable String eventType) {
        return eventStoreService.getEventsByType(eventType);
    }
    
    @GetMapping("/aggregate-type/{aggregateType}")
    public List<EventStore> getEventsByAggregateType(@PathVariable String aggregateType) {
        return eventStoreService.getEventsByAggregateType(aggregateType);
    }
    
    @GetMapping("/sequence/{sequenceNumber}")
    public EventStore getEventBySequence(@PathVariable long sequenceNumber) {
        return eventStoreService.getEventBySequenceNumber(sequenceNumber);
    }
    
    @GetMapping("/range/{fromSequence}/{toSequence}")
    public List<EventStore> getEventsInRange(@PathVariable long fromSequence, @PathVariable long toSequence) {
        return eventStoreService.getEventsInRange(fromSequence, toSequence);
    }
    
    @PostMapping("/snapshots")
    public void createSnapshot(@RequestBody Map<String, Object> request) {
        String aggregateId = (String) request.get("aggregate_id");
        String aggregateType = (String) request.get("aggregate_type");
        String snapshotData = (String) request.get("snapshot_data");
        int snapshotVersion = ((Number) request.get("snapshot_version")).intValue();
        long sequenceNumber = ((Number) request.get("sequence_number")).longValue();
        
        eventStoreService.createSnapshot(aggregateId, aggregateType, snapshotData, snapshotVersion, sequenceNumber);
    }
    
    @PostMapping("/projections")
    public EventProjection createProjection(@RequestBody Map<String, Object> request) {
        String projectionName = (String) request.get("projection_name");
        String aggregateType = (String) request.get("aggregate_type");
        
        return projectionService.createProjection(projectionName, aggregateType);
    }
    
    @PostMapping("/projections/{projectionId}/rebuild")
    public void rebuildProjection(@PathVariable String projectionId) {
        projectionService.rebuildProjection(projectionId);
    }
    
    @PostMapping("/projections/{projectionId}/pause")
    public void pauseProjection(@PathVariable String projectionId) {
        projectionService.pauseProjection(projectionId);
    }
    
    @PostMapping("/projections/{projectionId}/resume")
    public void resumeProjection(@PathVariable String projectionId) {
        projectionService.resumeProjection(projectionId);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class EventSourcingApplication {
    public static void main(String[] args) {
        SpringApplication.run(EventSourcingApplication.class, args);
    }
}
```

## Scalability Considerations

### Event Storage
- **Database Sharding**: Shard events by aggregate ID or time
- **Event Compression**: Compress old events to save storage
- **Event Archival**: Move old events to cheaper storage

### Event Processing
- **Event Streaming**: Use Kafka for real-time event processing
- **Parallel Processing**: Process events in parallel across multiple workers
- **Event Batching**: Batch events for better throughput

### Performance Optimization
- **Event Snapshots**: Create snapshots to avoid replaying all events
- **Read Models**: Pre-compute read models for faster queries
- **Event Indexing**: Index events for faster retrieval

## Capacity Planning

### Assumptions
- 1M events per second
- Average event size: 1KB
- 7 years retention
- Event processing latency: <100ms

### Storage
- Daily events: 1M * 1KB * 86400 = 86GB/day
- 7 years retention: 86GB * 365 * 7 = 220TB
- Snapshots: 10% overhead = 22TB
- Total: ~242TB

### Servers
- Event store: 10+ database instances
- Event processors: 20+ instances
- Kafka brokers: 5+ instances
- Read model databases: 5+ instances
