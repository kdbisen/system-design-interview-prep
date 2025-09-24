# 14. Distributed Logging System (Bonus)

## Problem Statement

Design a distributed logging system that can:
- Collect logs from multiple services and applications
- Store and index logs for fast searching
- Provide real-time log streaming and alerting
- Support log aggregation and correlation
- Handle high-volume log ingestion
- Provide log retention and archival

## Requirements

### Functional Requirements
- Collect logs from multiple sources (applications, services, infrastructure)
- Real-time log streaming and search
- Log aggregation and correlation by trace ID
- Log retention policies and archival
- Alerting based on log patterns
- Log parsing and structured data extraction

### Non-Functional Requirements
- Handle 1M+ log entries per second
- Sub-second search response time
- 99.9% availability
- Support 7+ years of log retention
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
                    │  Log        │
                    │  Collectors │
                    └─────────────┘
                           │
                    ┌─────────────┐
                    │  Message    │
                    │  Queue      │
                    │  (Kafka)    │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Log         │  │  Log         │  │  Log         │
│  Processor   │  │  Processor   │  │  Processor   │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Elasticsearch│  │  Log Storage   │  │  Alert       │
│  (Search)     │  │  (S3/HDFS)    │  │  Engine      │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Implementation

### Distributed Logging Service

```java
package com.logging.distributed;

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
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

// Entity Classes
@Entity
@Table(name = "log_sources")
@EntityListeners(AuditingEntityListener.class)
public class LogSource {
    @Id
    private String id;
    
    private String name;
    private String type; // 'application', 'service', 'infrastructure'
    private String host;
    private int port;
    private String logPath;
    private String logFormat; // 'json', 'text', 'syslog'
    private boolean isActive = true;
    private String metadata; // JSON string
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public LogSource() {}
    
    public LogSource(String id, String name, String type, String host) {
        this.id = id;
        this.name = name;
        this.type = type;
        this.host = host;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    
    public String getLogPath() { return logPath; }
    public void setLogPath(String logPath) { this.logPath = logPath; }
    
    public String getLogFormat() { return logFormat; }
    public void setLogFormat(String logFormat) { this.logFormat = logFormat; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public String getMetadata() { return metadata; }
    public void setMetadata(String metadata) { this.metadata = metadata; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "log_retention_policies")
@EntityListeners(AuditingEntityListener.class)
public class LogRetentionPolicy {
    @Id
    private String id;
    
    private String name;
    private String sourcePattern; // Pattern to match log sources
    private String logLevelPattern; // Pattern to match log levels
    private int retentionDays;
    private String archiveLocation; // S3, HDFS, etc.
    private boolean isActive = true;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public LogRetentionPolicy() {}
    
    public LogRetentionPolicy(String id, String name, int retentionDays) {
        this.id = id;
        this.name = name;
        this.retentionDays = retentionDays;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getSourcePattern() { return sourcePattern; }
    public void setSourcePattern(String sourcePattern) { this.sourcePattern = sourcePattern; }
    
    public String getLogLevelPattern() { return logLevelPattern; }
    public void setLogLevelPattern(String logLevelPattern) { this.logLevelPattern = logLevelPattern; }
    
    public int getRetentionDays() { return retentionDays; }
    public void setRetentionDays(int retentionDays) { this.retentionDays = retentionDays; }
    
    public String getArchiveLocation() { return archiveLocation; }
    public void setArchiveLocation(String archiveLocation) { this.archiveLocation = archiveLocation; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "log_alerts")
@EntityListeners(AuditingEntityListener.class)
public class LogAlert {
    @Id
    private String id;
    
    private String name;
    private String query; // Elasticsearch query
    private String condition; // 'count', 'rate', 'pattern'
    private int threshold;
    private String timeWindow; // '1m', '5m', '1h'
    private String severity; // 'low', 'medium', 'high', 'critical'
    private String notificationChannel; // 'email', 'slack', 'webhook'
    private boolean isActive = true;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public LogAlert() {}
    
    public LogAlert(String id, String name, String query, String condition, int threshold) {
        this.id = id;
        this.name = name;
        this.query = query;
        this.condition = condition;
        this.threshold = threshold;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getQuery() { return query; }
    public void setQuery(String query) { this.query = query; }
    
    public String getCondition() { return condition; }
    public void setCondition(String condition) { this.condition = condition; }
    
    public int getThreshold() { return threshold; }
    public void setThreshold(int threshold) { this.threshold = threshold; }
    
    public String getTimeWindow() { return timeWindow; }
    public void setTimeWindow(String timeWindow) { this.timeWindow = timeWindow; }
    
    public String getSeverity() { return severity; }
    public void setSeverity(String severity) { this.severity = severity; }
    
    public String getNotificationChannel() { return notificationChannel; }
    public void setNotificationChannel(String notificationChannel) { this.notificationChannel = notificationChannel; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

// Elasticsearch Document
@Document(indexName = "logs")
public class LogEntry {
    @Id
    private String id;
    
    @Field(type = FieldType.Text)
    private String message;
    
    @Field(type = FieldType.Keyword)
    private String level;
    
    @Field(type = FieldType.Keyword)
    private String source;
    
    @Field(type = FieldType.Keyword)
    private String service;
    
    @Field(type = FieldType.Keyword)
    private String traceId;
    
    @Field(type = FieldType.Keyword)
    private String spanId;
    
    @Field(type = FieldType.Date)
    private LocalDateTime timestamp;
    
    @Field(type = FieldType.Object)
    private Map<String, Object> fields;
    
    @Field(type = FieldType.Text)
    private String rawLog;
    
    // Constructors, getters, setters
    public LogEntry() {}
    
    public LogEntry(String id, String message, String level, String source, String service) {
        this.id = id;
        this.message = message;
        this.level = level;
        this.source = source;
        this.service = service;
        this.timestamp = LocalDateTime.now();
        this.fields = new HashMap<>();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
    
    public String getLevel() { return level; }
    public void setLevel(String level) { this.level = level; }
    
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
    
    public String getService() { return service; }
    public void setService(String service) { this.service = service; }
    
    public String getTraceId() { return traceId; }
    public void setTraceId(String traceId) { this.traceId = traceId; }
    
    public String getSpanId() { return spanId; }
    public void setSpanId(String spanId) { this.spanId = spanId; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
    
    public Map<String, Object> getFields() { return fields; }
    public void setFields(Map<String, Object> fields) { this.fields = fields; }
    
    public String getRawLog() { return rawLog; }
    public void setRawLog(String rawLog) { this.rawLog = rawLog; }
}

// Service Classes
@Service
public class LogCollectionService {
    
    @Autowired
    private KafkaTemplate<String, LogEntry> kafkaTemplate;
    
    @Autowired
    private LogSourceRepository sourceRepository;
    
    private final Map<String, LogParser> parsers = new ConcurrentHashMap<>();
    
    public void collectLog(String sourceId, String rawLog) {
        LogSource source = sourceRepository.findById(sourceId)
            .orElseThrow(() -> new RuntimeException("Log source not found"));
        
        LogParser parser = getParser(source.getLogFormat());
        LogEntry logEntry = parser.parse(rawLog, source);
        
        // Send to Kafka for processing
        kafkaTemplate.send("logs", logEntry);
    }
    
    public void collectLogs(String sourceId, List<String> rawLogs) {
        LogSource source = sourceRepository.findById(sourceId)
            .orElseThrow(() -> new RuntimeException("Log source not found"));
        
        LogParser parser = getParser(source.getLogFormat());
        
        for (String rawLog : rawLogs) {
            LogEntry logEntry = parser.parse(rawLog, source);
            kafkaTemplate.send("logs", logEntry);
        }
    }
    
    private LogParser getParser(String format) {
        return parsers.computeIfAbsent(format, this::createParser);
    }
    
    private LogParser createParser(String format) {
        switch (format.toLowerCase()) {
            case "json":
                return new JsonLogParser();
            case "syslog":
                return new SyslogParser();
            case "text":
            default:
                return new TextLogParser();
        }
    }
}

// Log Parsers
public interface LogParser {
    LogEntry parse(String rawLog, LogSource source);
}

@Component
public class JsonLogParser implements LogParser {
    
    @Override
    public LogEntry parse(String rawLog, LogSource source) {
        try {
            // Parse JSON log
            Map<String, Object> jsonData = parseJson(rawLog);
            
            LogEntry logEntry = new LogEntry();
            logEntry.setId(UUID.randomUUID().toString());
            logEntry.setMessage((String) jsonData.getOrDefault("message", rawLog));
            logEntry.setLevel((String) jsonData.getOrDefault("level", "INFO"));
            logEntry.setSource(source.getName());
            logEntry.setService((String) jsonData.getOrDefault("service", source.getName()));
            logEntry.setTraceId((String) jsonData.get("traceId"));
            logEntry.setSpanId((String) jsonData.get("spanId"));
            logEntry.setTimestamp(parseTimestamp((String) jsonData.get("timestamp")));
            logEntry.setRawLog(rawLog);
            
            // Store additional fields
            Map<String, Object> fields = new HashMap<>(jsonData);
            fields.remove("message");
            fields.remove("level");
            fields.remove("service");
            fields.remove("traceId");
            fields.remove("spanId");
            fields.remove("timestamp");
            logEntry.setFields(fields);
            
            return logEntry;
            
        } catch (Exception e) {
            // Fallback to text parsing
            return createFallbackLogEntry(rawLog, source);
        }
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
    
    private LocalDateTime parseTimestamp(String timestamp) {
        if (timestamp == null) {
            return LocalDateTime.now();
        }
        // Parse timestamp - simplified implementation
        return LocalDateTime.now();
    }
    
    private LogEntry createFallbackLogEntry(String rawLog, LogSource source) {
        LogEntry logEntry = new LogEntry();
        logEntry.setId(UUID.randomUUID().toString());
        logEntry.setMessage(rawLog);
        logEntry.setLevel("INFO");
        logEntry.setSource(source.getName());
        logEntry.setService(source.getName());
        logEntry.setTimestamp(LocalDateTime.now());
        logEntry.setRawLog(rawLog);
        return logEntry;
    }
}

@Component
public class SyslogParser implements LogParser {
    
    private final Pattern SYSLOG_PATTERN = Pattern.compile(
        "<(\\d+)>(\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d+Z)\\s+(\\S+)\\s+(.*)"
    );
    
    @Override
    public LogEntry parse(String rawLog, LogSource source) {
        Matcher matcher = SYSLOG_PATTERN.matcher(rawLog);
        
        if (matcher.matches()) {
            int priority = Integer.parseInt(matcher.group(1));
            String timestamp = matcher.group(2);
            String hostname = matcher.group(3);
            String message = matcher.group(4);
            
            LogEntry logEntry = new LogEntry();
            logEntry.setId(UUID.randomUUID().toString());
            logEntry.setMessage(message);
            logEntry.setLevel(getLogLevel(priority));
            logEntry.setSource(source.getName());
            logEntry.setService(hostname);
            logEntry.setTimestamp(parseTimestamp(timestamp));
            logEntry.setRawLog(rawLog);
            
            return logEntry;
        } else {
            // Fallback to text parsing
            return createFallbackLogEntry(rawLog, source);
        }
    }
    
    private String getLogLevel(int priority) {
        int severity = priority & 0x07;
        switch (severity) {
            case 0: return "EMERGENCY";
            case 1: return "ALERT";
            case 2: return "CRITICAL";
            case 3: return "ERROR";
            case 4: return "WARNING";
            case 5: return "NOTICE";
            case 6: return "INFO";
            case 7: return "DEBUG";
            default: return "INFO";
        }
    }
    
    private LocalDateTime parseTimestamp(String timestamp) {
        // Parse RFC3339 timestamp - simplified implementation
        return LocalDateTime.now();
    }
    
    private LogEntry createFallbackLogEntry(String rawLog, LogSource source) {
        LogEntry logEntry = new LogEntry();
        logEntry.setId(UUID.randomUUID().toString());
        logEntry.setMessage(rawLog);
        logEntry.setLevel("INFO");
        logEntry.setSource(source.getName());
        logEntry.setService(source.getName());
        logEntry.setTimestamp(LocalDateTime.now());
        logEntry.setRawLog(rawLog);
        return logEntry;
    }
}

@Component
public class TextLogParser implements LogParser {
    
    @Override
    public LogEntry parse(String rawLog, LogSource source) {
        LogEntry logEntry = new LogEntry();
        logEntry.setId(UUID.randomUUID().toString());
        logEntry.setMessage(rawLog);
        logEntry.setLevel("INFO");
        logEntry.setSource(source.getName());
        logEntry.setService(source.getName());
        logEntry.setTimestamp(LocalDateTime.now());
        logEntry.setRawLog(rawLog);
        
        return logEntry;
    }
}

@Service
public class LogProcessingService {
    
    @Autowired
    private LogEntryRepository logEntryRepository;
    
    @Autowired
    private LogRetentionPolicyRepository retentionPolicyRepository;
    
    @KafkaListener(topics = "logs", groupId = "log-processor")
    public void processLog(LogEntry logEntry) {
        try {
            // Enrich log entry
            enrichLogEntry(logEntry);
            
            // Apply retention policies
            applyRetentionPolicies(logEntry);
            
            // Store in Elasticsearch
            logEntryRepository.save(logEntry);
            
        } catch (Exception e) {
            // Log error and continue processing
            System.err.println("Error processing log: " + e.getMessage());
        }
    }
    
    private void enrichLogEntry(LogEntry logEntry) {
        // Add additional metadata
        Map<String, Object> fields = logEntry.getFields();
        if (fields == null) {
            fields = new HashMap<>();
            logEntry.setFields(fields);
        }
        
        // Add environment information
        fields.put("environment", System.getProperty("environment", "unknown"));
        fields.put("region", System.getProperty("region", "unknown"));
        
        // Extract structured data from message
        extractStructuredData(logEntry);
    }
    
    private void extractStructuredData(LogEntry logEntry) {
        String message = logEntry.getMessage();
        
        // Extract IP addresses
        Pattern ipPattern = Pattern.compile("\\b(?:[0-9]{1,3}\\.){3}[0-9]{1,3}\\b");
        Matcher ipMatcher = ipPattern.matcher(message);
        if (ipMatcher.find()) {
            logEntry.getFields().put("ip_address", ipMatcher.group());
        }
        
        // Extract URLs
        Pattern urlPattern = Pattern.compile("https?://[^\\s]+");
        Matcher urlMatcher = urlPattern.matcher(message);
        if (urlMatcher.find()) {
            logEntry.getFields().put("url", urlMatcher.group());
        }
        
        // Extract error codes
        Pattern errorPattern = Pattern.compile("(?:error|exception|fail)[\\s:]+(\\d+)", Pattern.CASE_INSENSITIVE);
        Matcher errorMatcher = errorPattern.matcher(message);
        if (errorMatcher.find()) {
            logEntry.getFields().put("error_code", errorMatcher.group(1));
        }
    }
    
    private void applyRetentionPolicies(LogEntry logEntry) {
        List<LogRetentionPolicy> policies = retentionPolicyRepository.findByIsActiveTrue();
        
        for (LogRetentionPolicy policy : policies) {
            if (matchesPolicy(logEntry, policy)) {
                // Apply retention policy
                LocalDateTime expirationDate = logEntry.getTimestamp().plusDays(policy.getRetentionDays());
                logEntry.getFields().put("retention_expiration", expirationDate);
                logEntry.getFields().put("archive_location", policy.getArchiveLocation());
                break;
            }
        }
    }
    
    private boolean matchesPolicy(LogEntry logEntry, LogRetentionPolicy policy) {
        // Check source pattern
        if (policy.getSourcePattern() != null) {
            if (!logEntry.getSource().matches(policy.getSourcePattern())) {
                return false;
            }
        }
        
        // Check log level pattern
        if (policy.getLogLevelPattern() != null) {
            if (!logEntry.getLevel().matches(policy.getLogLevelPattern())) {
                return false;
            }
        }
        
        return true;
    }
}

@Service
public class LogSearchService {
    
    @Autowired
    private LogEntryRepository logEntryRepository;
    
    public List<LogEntry> searchLogs(String query, String level, String service, 
                                   LocalDateTime startTime, LocalDateTime endTime, 
                                   int limit, int offset) {
        // Build Elasticsearch query
        Map<String, Object> searchQuery = buildSearchQuery(query, level, service, startTime, endTime);
        
        // Execute search
        return logEntryRepository.searchByQuery(searchQuery, limit, offset);
    }
    
    public List<LogEntry> searchByTraceId(String traceId) {
        return logEntryRepository.findByTraceIdOrderByTimestampAsc(traceId);
    }
    
    public Map<String, Long> getLogLevelCounts(LocalDateTime startTime, LocalDateTime endTime) {
        return logEntryRepository.getLogLevelCounts(startTime, endTime);
    }
    
    public Map<String, Long> getServiceCounts(LocalDateTime startTime, LocalDateTime endTime) {
        return logEntryRepository.getServiceCounts(startTime, endTime);
    }
    
    private Map<String, Object> buildSearchQuery(String query, String level, String service, 
                                               LocalDateTime startTime, LocalDateTime endTime) {
        Map<String, Object> searchQuery = new HashMap<>();
        
        // Add text query
        if (query != null && !query.isEmpty()) {
            Map<String, Object> matchQuery = new HashMap<>();
            matchQuery.put("message", query);
            searchQuery.put("match", matchQuery);
        }
        
        // Add filters
        List<Map<String, Object>> filters = new ArrayList<>();
        
        if (level != null && !level.isEmpty()) {
            Map<String, Object> levelFilter = new HashMap<>();
            Map<String, Object> termQuery = new HashMap<>();
            termQuery.put("level", level);
            levelFilter.put("term", termQuery);
            filters.add(levelFilter);
        }
        
        if (service != null && !service.isEmpty()) {
            Map<String, Object> serviceFilter = new HashMap<>();
            Map<String, Object> termQuery = new HashMap<>();
            termQuery.put("service", service);
            serviceFilter.put("term", termQuery);
            filters.add(serviceFilter);
        }
        
        if (startTime != null && endTime != null) {
            Map<String, Object> timeFilter = new HashMap<>();
            Map<String, Object> rangeQuery = new HashMap<>();
            Map<String, Object> timestampRange = new HashMap<>();
            timestampRange.put("gte", startTime);
            timestampRange.put("lte", endTime);
            rangeQuery.put("timestamp", timestampRange);
            timeFilter.put("range", rangeQuery);
            filters.add(timeFilter);
        }
        
        if (!filters.isEmpty()) {
            Map<String, Object> boolQuery = new HashMap<>();
            boolQuery.put("filter", filters);
            searchQuery.put("bool", boolQuery);
        }
        
        return searchQuery;
    }
}

@Service
public class LogAlertService {
    
    @Autowired
    private LogAlertRepository alertRepository;
    
    @Autowired
    private LogSearchService searchService;
    
    @Autowired
    private NotificationService notificationService;
    
    @Scheduled(fixedDelay = 60000) // Every minute
    public void checkAlerts() {
        List<LogAlert> activeAlerts = alertRepository.findByIsActiveTrue();
        
        for (LogAlert alert : activeAlerts) {
            try {
                checkAlert(alert);
            } catch (Exception e) {
                System.err.println("Error checking alert " + alert.getName() + ": " + e.getMessage());
            }
        }
    }
    
    private void checkAlert(LogAlert alert) {
        LocalDateTime endTime = LocalDateTime.now();
        LocalDateTime startTime = calculateStartTime(endTime, alert.getTimeWindow());
        
        // Execute alert query
        List<LogEntry> results = searchService.searchLogs(
            alert.getQuery(), null, null, startTime, endTime, 1000, 0
        );
        
        boolean shouldAlert = false;
        int count = results.size();
        
        switch (alert.getCondition().toLowerCase()) {
            case "count":
                shouldAlert = count >= alert.getThreshold();
                break;
            case "rate":
                long timeWindowSeconds = parseTimeWindow(alert.getTimeWindow());
                double rate = (double) count / timeWindowSeconds;
                shouldAlert = rate >= alert.getThreshold();
                break;
            case "pattern":
                // Check for specific patterns in logs
                shouldAlert = checkPattern(results, alert.getQuery());
                break;
        }
        
        if (shouldAlert) {
            sendAlert(alert, count, results);
        }
    }
    
    private LocalDateTime calculateStartTime(LocalDateTime endTime, String timeWindow) {
        long seconds = parseTimeWindow(timeWindow);
        return endTime.minusSeconds(seconds);
    }
    
    private long parseTimeWindow(String timeWindow) {
        if (timeWindow.endsWith("m")) {
            return Long.parseLong(timeWindow.substring(0, timeWindow.length() - 1)) * 60;
        } else if (timeWindow.endsWith("h")) {
            return Long.parseLong(timeWindow.substring(0, timeWindow.length() - 1)) * 3600;
        } else if (timeWindow.endsWith("d")) {
            return Long.parseLong(timeWindow.substring(0, timeWindow.length() - 1)) * 86400;
        }
        return Long.parseLong(timeWindow);
    }
    
    private boolean checkPattern(List<LogEntry> logs, String pattern) {
        Pattern regexPattern = Pattern.compile(pattern, Pattern.CASE_INSENSITIVE);
        
        for (LogEntry log : logs) {
            if (regexPattern.matcher(log.getMessage()).find()) {
                return true;
            }
        }
        
        return false;
    }
    
    private void sendAlert(LogAlert alert, int count, List<LogEntry> logs) {
        String message = String.format(
            "Alert: %s\nCondition: %s\nCount: %d\nThreshold: %d\nTime Window: %s",
            alert.getName(), alert.getCondition(), count, alert.getThreshold(), alert.getTimeWindow()
        );
        
        notificationService.sendNotification(alert.getNotificationChannel(), message);
    }
}

@Service
public class LogRetentionService {
    
    @Autowired
    private LogEntryRepository logEntryRepository;
    
    @Autowired
    private ArchiveService archiveService;
    
    @Scheduled(cron = "0 0 2 * * ?") // Daily at 2 AM
    public void processRetention() {
        List<LogEntry> expiredLogs = logEntryRepository.findExpiredLogs();
        
        for (LogEntry log : expiredLogs) {
            try {
                // Archive log
                String archiveLocation = archiveService.archiveLog(log);
                
                // Update log entry with archive location
                log.getFields().put("archived", true);
                log.getFields().put("archive_location", archiveLocation);
                logEntryRepository.save(log);
                
            } catch (Exception e) {
                System.err.println("Error archiving log " + log.getId() + ": " + e.getMessage());
            }
        }
    }
}

@Service
public class ArchiveService {
    
    public String archiveLog(LogEntry log) {
        // In real implementation, archive to S3, HDFS, etc.
        String archiveLocation = "s3://logs-archive/" + log.getId() + ".json";
        
        // Archive implementation would go here
        
        return archiveLocation;
    }
}

@Service
public class NotificationService {
    
    public void sendNotification(String channel, String message) {
        switch (channel.toLowerCase()) {
            case "email":
                sendEmailNotification(message);
                break;
            case "slack":
                sendSlackNotification(message);
                break;
            case "webhook":
                sendWebhookNotification(message);
                break;
            default:
                System.out.println("Notification: " + message);
        }
    }
    
    private void sendEmailNotification(String message) {
        // Email implementation
    }
    
    private void sendSlackNotification(String message) {
        // Slack implementation
    }
    
    private void sendWebhookNotification(String message) {
        // Webhook implementation
    }
}

// Repository Interfaces
@Repository
public interface LogSourceRepository extends JpaRepository<LogSource, String> {
    List<LogSource> findByIsActiveTrue();
}

@Repository
public interface LogRetentionPolicyRepository extends JpaRepository<LogRetentionPolicy, String> {
    List<LogRetentionPolicy> findByIsActiveTrue();
}

@Repository
public interface LogAlertRepository extends JpaRepository<LogAlert, String> {
    List<LogAlert> findByIsActiveTrue();
}

@Repository
public interface LogEntryRepository extends ElasticsearchRepository<LogEntry, String> {
    List<LogEntry> findByTraceIdOrderByTimestampAsc(String traceId);
    List<LogEntry> findExpiredLogs();
    List<LogEntry> searchByQuery(Map<String, Object> query, int limit, int offset);
    Map<String, Long> getLogLevelCounts(LocalDateTime startTime, LocalDateTime endTime);
    Map<String, Long> getServiceCounts(LocalDateTime startTime, LocalDateTime endTime);
}

// REST Controller
@RestController
@RequestMapping("/api/v1/logs")
public class LogController {
    
    @Autowired
    private LogCollectionService collectionService;
    
    @Autowired
    private LogSearchService searchService;
    
    @Autowired
    private LogSourceRepository sourceRepository;
    
    @PostMapping("/collect/{sourceId}")
    public void collectLog(@PathVariable String sourceId, @RequestBody Map<String, String> request) {
        String rawLog = request.get("log");
        collectionService.collectLog(sourceId, rawLog);
    }
    
    @PostMapping("/collect/{sourceId}/batch")
    public void collectLogs(@PathVariable String sourceId, @RequestBody Map<String, List<String>> request) {
        List<String> rawLogs = request.get("logs");
        collectionService.collectLogs(sourceId, rawLogs);
    }
    
    @GetMapping("/search")
    public List<LogEntry> searchLogs(
            @RequestParam(required = false) String query,
            @RequestParam(required = false) String level,
            @RequestParam(required = false) String service,
            @RequestParam(required = false) String startTime,
            @RequestParam(required = false) String endTime,
            @RequestParam(defaultValue = "100") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        LocalDateTime start = startTime != null ? LocalDateTime.parse(startTime) : null;
        LocalDateTime end = endTime != null ? LocalDateTime.parse(endTime) : null;
        
        return searchService.searchLogs(query, level, service, start, end, limit, offset);
    }
    
    @GetMapping("/trace/{traceId}")
    public List<LogEntry> getLogsByTraceId(@PathVariable String traceId) {
        return searchService.searchByTraceId(traceId);
    }
    
    @GetMapping("/stats/levels")
    public Map<String, Long> getLogLevelCounts(
            @RequestParam String startTime,
            @RequestParam String endTime) {
        
        LocalDateTime start = LocalDateTime.parse(startTime);
        LocalDateTime end = LocalDateTime.parse(endTime);
        
        return searchService.getLogLevelCounts(start, end);
    }
    
    @GetMapping("/stats/services")
    public Map<String, Long> getServiceCounts(
            @RequestParam String startTime,
            @RequestParam String endTime) {
        
        LocalDateTime start = LocalDateTime.parse(startTime);
        LocalDateTime end = LocalDateTime.parse(endTime);
        
        return searchService.getServiceCounts(start, end);
    }
    
    @PostMapping("/sources")
    public LogSource createLogSource(@RequestBody Map<String, Object> request) {
        LogSource source = new LogSource();
        source.setId(UUID.randomUUID().toString());
        source.setName((String) request.get("name"));
        source.setType((String) request.get("type"));
        source.setHost((String) request.get("host"));
        source.setPort(((Number) request.getOrDefault("port", 0)).intValue());
        source.setLogPath((String) request.get("log_path"));
        source.setLogFormat((String) request.getOrDefault("log_format", "text"));
        
        return sourceRepository.save(source);
    }
    
    @GetMapping("/sources")
    public List<LogSource> getLogSources() {
        return sourceRepository.findByIsActiveTrue();
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
@EnableScheduling
public class DistributedLoggingApplication {
    public static void main(String[] args) {
        SpringApplication.run(DistributedLoggingApplication.class, args);
    }
}
```

## Scalability Considerations

### Log Ingestion
- **Kafka Clustering**: Use Kafka clusters for high-throughput log ingestion
- **Partitioning**: Partition logs by service or time for better performance
- **Compression**: Compress logs to reduce storage and network usage

### Storage Optimization
- **Elasticsearch Clustering**: Use Elasticsearch clusters for search
- **Index Management**: Create time-based indices for better performance
- **Data Tiering**: Move old data to cheaper storage tiers

### Performance Optimization
- **Batch Processing**: Process logs in batches for better throughput
- **Async Processing**: Use async processing for non-critical operations
- **Caching**: Cache frequently accessed log data

## Capacity Planning

### Assumptions
- 1M log entries per second
- Average log size: 1KB
- 7 years retention
- Search latency: <1 second

### Storage
- Daily logs: 1M * 1KB * 86400 = 86GB/day
- 7 years retention: 86GB * 365 * 7 = 220TB
- Elasticsearch overhead: 50% = 330TB
- Total: ~330TB

### Servers
- Kafka brokers: 10+ instances
- Log processors: 20+ instances
- Elasticsearch nodes: 50+ instances
- Archive storage: S3/HDFS clusters
