# 9. Real-time Analytics System (Google Analytics)

## Problem Statement

Design a real-time analytics system like Google Analytics that supports:
- Real-time data collection and processing
- Event tracking and user behavior analysis
- Real-time dashboards and reporting
- Data aggregation and rollup
- Custom metrics and dimensions
- Data export and API access

## Requirements

### Functional Requirements
- Track page views, events, and user interactions
- Real-time data processing and aggregation
- Custom dashboards and reports
- User segmentation and cohort analysis
- Real-time alerts and notifications
- Data export and API access
- A/B testing and experimentation

### Non-Functional Requirements
- Process 1M+ events per second
- Sub-second data availability
- High availability (99.9%)
- Scalable to 1B+ events per day
- Low latency queries (< 100ms)
- Data retention for 2+ years

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Web       │    │   Mobile    │    │   API       │
│   Client    │    │   Client    │    │   Client    │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌─────────────┐
                    │  Load       │
                    │  Balancer   │
                    └─────────────┘
                           │
                    ┌─────────────┐
                    │  Event      │
                    │  Collector  │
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
│  Stream      │  │  Batch        │  │  Real-time   │
│  Processor   │  │  Processor   │  │  Aggregator  │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Real-time   │  │  Historical    │  │  Dashboard   │
│  Database    │  │  Database      │  │  Service     │
│  (ClickHouse)│  │  (ClickHouse)  │  │  (React)     │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Database Schema

```sql
-- Events table (raw events)
CREATE TABLE events (
    id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    user_id VARCHAR(100),
    session_id VARCHAR(100),
    page_url VARCHAR(2000),
    page_title VARCHAR(500),
    referrer VARCHAR(2000),
    user_agent TEXT,
    ip_address VARCHAR(45),
    country VARCHAR(2),
    city VARCHAR(100),
    device_type VARCHAR(20),
    browser VARCHAR(50),
    os VARCHAR(50),
    screen_resolution VARCHAR(20),
    custom_properties JSON,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    date DATE GENERATED ALWAYS AS (DATE(timestamp)) STORED,
    hour INT GENERATED ALWAYS AS (EXTRACT(HOUR FROM timestamp)) STORED,
    INDEX idx_event_type (event_type),
    INDEX idx_user_id (user_id),
    INDEX idx_session_id (session_id),
    INDEX idx_timestamp (timestamp),
    INDEX idx_date (date)
) ENGINE = MergeTree()
PARTITION BY date
ORDER BY (event_type, timestamp);

-- Real-time aggregations
CREATE TABLE real_time_metrics (
    id UUID PRIMARY KEY,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(15,2) NOT NULL,
    dimensions JSON,
    aggregation_type VARCHAR(20) NOT NULL, -- 'count', 'sum', 'avg', 'max', 'min'
    time_window VARCHAR(20) NOT NULL, -- 'minute', 'hour', 'day'
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_metric_name (metric_name),
    INDEX idx_timestamp (timestamp),
    INDEX idx_time_window (time_window)
) ENGINE = MergeTree()
ORDER BY (metric_name, timestamp);

-- User sessions
CREATE TABLE user_sessions (
    session_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(100),
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    duration INT, -- in seconds
    page_views INT DEFAULT 0,
    events INT DEFAULT 0,
    bounce_rate DECIMAL(5,2),
    conversion_value DECIMAL(10,2) DEFAULT 0,
    traffic_source VARCHAR(50),
    campaign VARCHAR(100),
    medium VARCHAR(50),
    source VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_start_time (start_time),
    INDEX idx_traffic_source (traffic_source)
) ENGINE = MergeTree()
ORDER BY (start_time, user_id);

-- Page performance metrics
CREATE TABLE page_metrics (
    id UUID PRIMARY KEY,
    page_url VARCHAR(2000) NOT NULL,
    page_title VARCHAR(500),
    load_time INT, -- in milliseconds
    dom_ready_time INT,
    first_contentful_paint INT,
    largest_contentful_paint INT,
    first_input_delay INT,
    cumulative_layout_shift DECIMAL(5,3),
    session_id VARCHAR(100),
    user_id VARCHAR(100),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_page_url (page_url),
    INDEX idx_timestamp (timestamp),
    INDEX idx_session_id (session_id)
) ENGINE = MergeTree()
ORDER BY (page_url, timestamp);

-- Custom events
CREATE TABLE custom_events (
    id UUID PRIMARY KEY,
    event_name VARCHAR(100) NOT NULL,
    event_category VARCHAR(100),
    event_action VARCHAR(100),
    event_label VARCHAR(200),
    event_value DECIMAL(10,2),
    user_id VARCHAR(100),
    session_id VARCHAR(100),
    page_url VARCHAR(2000),
    custom_properties JSON,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_event_name (event_name),
    INDEX idx_user_id (user_id),
    INDEX idx_timestamp (timestamp)
) ENGINE = MergeTree()
ORDER BY (event_name, timestamp);

-- User properties
CREATE TABLE user_properties (
    user_id VARCHAR(100) PRIMARY KEY,
    properties JSON,
    first_seen TIMESTAMP,
    last_seen TIMESTAMP,
    total_sessions INT DEFAULT 0,
    total_page_views INT DEFAULT 0,
    total_events INT DEFAULT 0,
    lifetime_value DECIMAL(10,2) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_first_seen (first_seen),
    INDEX idx_last_seen (last_seen)
) ENGINE = MergeTree()
ORDER BY (user_id);
```

## Implementation

### Real-time Analytics Service

```java
package com.analytics.realtime;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.*;
import java.time.LocalDateTime;
import java.time.LocalDate;
import java.util.stream.Collectors;
import java.math.BigDecimal;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

// Entity Classes
@Entity
@Table(name = "events")
public class Event {
    @Id
    private String id;
    
    private String eventType;
    private String userId;
    private String sessionId;
    private String pageUrl;
    private String pageTitle;
    private String referrer;
    private String userAgent;
    private String ipAddress;
    private String country;
    private String city;
    private String deviceType;
    private String browser;
    private String os;
    private String screenResolution;
    private String customProperties; // JSON string
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public Event() {}
    
    public Event(String id, String eventType, String userId, String sessionId) {
        this.id = id;
        this.eventType = eventType;
        this.userId = userId;
        this.sessionId = sessionId;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getSessionId() { return sessionId; }
    public void setSessionId(String sessionId) { this.sessionId = sessionId; }
    
    public String getPageUrl() { return pageUrl; }
    public void setPageUrl(String pageUrl) { this.pageUrl = pageUrl; }
    
    public String getPageTitle() { return pageTitle; }
    public void setPageTitle(String pageTitle) { this.pageTitle = pageTitle; }
    
    public String getReferrer() { return referrer; }
    public void setReferrer(String referrer) { this.referrer = referrer; }
    
    public String getUserAgent() { return userAgent; }
    public void setUserAgent(String userAgent) { this.userAgent = userAgent; }
    
    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }
    
    public String getCountry() { return country; }
    public void setCountry(String country) { this.country = country; }
    
    public String getCity() { return city; }
    public void setCity(String city) { this.city = city; }
    
    public String getDeviceType() { return deviceType; }
    public void setDeviceType(String deviceType) { this.deviceType = deviceType; }
    
    public String getBrowser() { return browser; }
    public void setBrowser(String browser) { this.browser = browser; }
    
    public String getOs() { return os; }
    public void setOs(String os) { this.os = os; }
    
    public String getScreenResolution() { return screenResolution; }
    public void setScreenResolution(String screenResolution) { this.screenResolution = screenResolution; }
    
    public String getCustomProperties() { return customProperties; }
    public void setCustomProperties(String customProperties) { this.customProperties = customProperties; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

@Entity
@Table(name = "real_time_metrics")
public class RealTimeMetric {
    @Id
    private String id;
    
    private String metricName;
    private BigDecimal metricValue;
    private String dimensions; // JSON string
    private String aggregationType;
    private String timeWindow;
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public RealTimeMetric() {}
    
    public RealTimeMetric(String id, String metricName, BigDecimal metricValue, String aggregationType, String timeWindow) {
        this.id = id;
        this.metricName = metricName;
        this.metricValue = metricValue;
        this.aggregationType = aggregationType;
        this.timeWindow = timeWindow;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getMetricName() { return metricName; }
    public void setMetricName(String metricName) { this.metricName = metricName; }
    
    public BigDecimal getMetricValue() { return metricValue; }
    public void setMetricValue(BigDecimal metricValue) { this.metricValue = metricValue; }
    
    public String getDimensions() { return dimensions; }
    public void setDimensions(String dimensions) { this.dimensions = dimensions; }
    
    public String getAggregationType() { return aggregationType; }
    public void setAggregationType(String aggregationType) { this.aggregationType = aggregationType; }
    
    public String getTimeWindow() { return timeWindow; }
    public void setTimeWindow(String timeWindow) { this.timeWindow = timeWindow; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

@Entity
@Table(name = "user_sessions")
public class UserSession {
    @Id
    private String sessionId;
    
    private String userId;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private Integer duration;
    private int pageViews = 0;
    private int events = 0;
    private BigDecimal bounceRate;
    private BigDecimal conversionValue = BigDecimal.ZERO;
    private String trafficSource;
    private String campaign;
    private String medium;
    private String source;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public UserSession() {}
    
    public UserSession(String sessionId, String userId) {
        this.sessionId = sessionId;
        this.userId = userId;
        this.startTime = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getSessionId() { return sessionId; }
    public void setSessionId(String sessionId) { this.sessionId = sessionId; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public LocalDateTime getStartTime() { return startTime; }
    public void setStartTime(LocalDateTime startTime) { this.startTime = startTime; }
    
    public LocalDateTime getEndTime() { return endTime; }
    public void setEndTime(LocalDateTime endTime) { this.endTime = endTime; }
    
    public Integer getDuration() { return duration; }
    public void setDuration(Integer duration) { this.duration = duration; }
    
    public int getPageViews() { return pageViews; }
    public void setPageViews(int pageViews) { this.pageViews = pageViews; }
    
    public int getEvents() { return events; }
    public void setEvents(int events) { this.events = events; }
    
    public BigDecimal getBounceRate() { return bounceRate; }
    public void setBounceRate(BigDecimal bounceRate) { this.bounceRate = bounceRate; }
    
    public BigDecimal getConversionValue() { return conversionValue; }
    public void setConversionValue(BigDecimal conversionValue) { this.conversionValue = conversionValue; }
    
    public String getTrafficSource() { return trafficSource; }
    public void setTrafficSource(String trafficSource) { this.trafficSource = trafficSource; }
    
    public String getCampaign() { return campaign; }
    public void setCampaign(String campaign) { this.campaign = campaign; }
    
    public String getMedium() { return medium; }
    public void setMedium(String medium) { this.medium = medium; }
    
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

// Service Classes
@Service
public class EventCollectorService {
    
    @Autowired
    private KafkaTemplate<String, Event> kafkaTemplate;
    
    @Autowired
    private EventRepository eventRepository;
    
    @Autowired
    private UserSessionRepository sessionRepository;
    
    public void trackEvent(Event event) {
        // Validate event
        validateEvent(event);
        
        // Enrich event with additional data
        enrichEvent(event);
        
        // Send to Kafka for real-time processing
        kafkaTemplate.send("events", event.getId(), event);
        
        // Store in database for batch processing
        eventRepository.save(event);
        
        // Update session metrics
        updateSessionMetrics(event);
    }
    
    private void validateEvent(Event event) {
        if (event.getEventType() == null || event.getEventType().isEmpty()) {
            throw new RuntimeException("Event type is required");
        }
        if (event.getSessionId() == null || event.getSessionId().isEmpty()) {
            throw new RuntimeException("Session ID is required");
        }
    }
    
    private void enrichEvent(Event event) {
        // Extract browser and OS from user agent
        if (event.getUserAgent() != null) {
            BrowserInfo browserInfo = parseUserAgent(event.getUserAgent());
            event.setBrowser(browserInfo.getBrowser());
            event.setOs(browserInfo.getOs());
            event.setDeviceType(browserInfo.getDeviceType());
        }
        
        // Get location from IP address
        if (event.getIpAddress() != null) {
            LocationInfo locationInfo = getLocationFromIP(event.getIpAddress());
            event.setCountry(locationInfo.getCountry());
            event.setCity(locationInfo.getCity());
        }
        
        // Extract referrer information
        if (event.getReferrer() != null) {
            ReferrerInfo referrerInfo = parseReferrer(event.getReferrer());
            // Set traffic source, medium, source, campaign
        }
    }
    
    private void updateSessionMetrics(Event event) {
        Optional<UserSession> sessionOpt = sessionRepository.findById(event.getSessionId());
        UserSession session;
        
        if (sessionOpt.isPresent()) {
            session = sessionOpt.get();
        } else {
            session = new UserSession(event.getSessionId(), event.getUserId());
            sessionRepository.save(session);
        }
        
        // Update session metrics based on event type
        switch (event.getEventType()) {
            case "page_view":
                session.setPageViews(session.getPageViews() + 1);
                break;
            case "event":
                session.setEvents(session.getEvents() + 1);
                break;
            case "conversion":
                // Update conversion value
                break;
        }
        
        sessionRepository.save(session);
    }
    
    private BrowserInfo parseUserAgent(String userAgent) {
        // Simplified user agent parsing
        BrowserInfo info = new BrowserInfo();
        if (userAgent.contains("Chrome")) {
            info.setBrowser("Chrome");
        } else if (userAgent.contains("Firefox")) {
            info.setBrowser("Firefox");
        } else if (userAgent.contains("Safari")) {
            info.setBrowser("Safari");
        }
        
        if (userAgent.contains("Windows")) {
            info.setOs("Windows");
        } else if (userAgent.contains("Mac")) {
            info.setOs("macOS");
        } else if (userAgent.contains("Linux")) {
            info.setOs("Linux");
        }
        
        if (userAgent.contains("Mobile")) {
            info.setDeviceType("Mobile");
        } else if (userAgent.contains("Tablet")) {
            info.setDeviceType("Tablet");
        } else {
            info.setDeviceType("Desktop");
        }
        
        return info;
    }
    
    private LocationInfo getLocationFromIP(String ipAddress) {
        // Simplified IP geolocation
        LocationInfo info = new LocationInfo();
        // In real implementation, use a geolocation service
        info.setCountry("US");
        info.setCity("San Francisco");
        return info;
    }
    
    private ReferrerInfo parseReferrer(String referrer) {
        // Simplified referrer parsing
        ReferrerInfo info = new ReferrerInfo();
        if (referrer.contains("google")) {
            info.setSource("google");
            info.setMedium("organic");
        } else if (referrer.contains("facebook")) {
            info.setSource("facebook");
            info.setMedium("social");
        }
        return info;
    }
}

@Service
public class RealTimeAggregatorService {
    
    private final Map<String, AtomicLong> realTimeCounters = new ConcurrentHashMap<>();
    private final Map<String, BigDecimal> realTimeSums = new ConcurrentHashMap<>();
    
    @KafkaListener(topics = "events", groupId = "realtime-aggregator")
    public void processEvent(Event event) {
        // Update real-time counters
        String counterKey = event.getEventType() + ":" + getCurrentMinute();
        realTimeCounters.computeIfAbsent(counterKey, k -> new AtomicLong(0)).incrementAndGet();
        
        // Update real-time sums for conversion events
        if ("conversion".equals(event.getEventType())) {
            String sumKey = "conversion_value:" + getCurrentMinute();
            BigDecimal value = extractConversionValue(event);
            realTimeSums.merge(sumKey, value, BigDecimal::add);
        }
        
        // Update session metrics
        updateSessionMetrics(event);
    }
    
    public Map<String, Object> getRealTimeMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        
        // Get current minute key
        String currentMinute = getCurrentMinute();
        
        // Page views in last minute
        String pageViewKey = "page_view:" + currentMinute;
        long pageViews = realTimeCounters.getOrDefault(pageViewKey, new AtomicLong(0)).get();
        metrics.put("page_views_last_minute", pageViews);
        
        // Events in last minute
        String eventKey = "event:" + currentMinute;
        long events = realTimeCounters.getOrDefault(eventKey, new AtomicLong(0)).get();
        metrics.put("events_last_minute", events);
        
        // Active users (sessions with activity in last 5 minutes)
        long activeUsers = getActiveUsers();
        metrics.put("active_users", activeUsers);
        
        // Conversion value in last minute
        String conversionKey = "conversion_value:" + currentMinute;
        BigDecimal conversionValue = realTimeSums.getOrDefault(conversionKey, BigDecimal.ZERO);
        metrics.put("conversion_value_last_minute", conversionValue);
        
        return metrics;
    }
    
    public List<Map<String, Object>> getRealTimeChartData(String metric, int minutes) {
        List<Map<String, Object>> data = new ArrayList<>();
        
        for (int i = minutes - 1; i >= 0; i--) {
            String minuteKey = getMinuteKey(i);
            String counterKey = metric + ":" + minuteKey;
            
            Map<String, Object> point = new HashMap<>();
            point.put("timestamp", minuteKey);
            point.put("value", realTimeCounters.getOrDefault(counterKey, new AtomicLong(0)).get());
            data.add(point);
        }
        
        return data;
    }
    
    private String getCurrentMinute() {
        LocalDateTime now = LocalDateTime.now();
        return now.getYear() + "-" + 
               String.format("%02d", now.getMonthValue()) + "-" + 
               String.format("%02d", now.getDayOfMonth()) + " " + 
               String.format("%02d", now.getHour()) + ":" + 
               String.format("%02d", now.getMinute());
    }
    
    private String getMinuteKey(int minutesAgo) {
        LocalDateTime time = LocalDateTime.now().minusMinutes(minutesAgo);
        return time.getYear() + "-" + 
               String.format("%02d", time.getMonthValue()) + "-" + 
               String.format("%02d", time.getDayOfMonth()) + " " + 
               String.format("%02d", time.getHour()) + ":" + 
               String.format("%02d", time.getMinute());
    }
    
    private BigDecimal extractConversionValue(Event event) {
        // Extract conversion value from custom properties
        // Simplified implementation
        return BigDecimal.valueOf(10.0);
    }
    
    private void updateSessionMetrics(Event event) {
        // Update session metrics in real-time
    }
    
    private long getActiveUsers() {
        // Count unique users with activity in last 5 minutes
        // Simplified implementation
        return 1000;
    }
}

@Service
public class AnalyticsQueryService {
    
    @Autowired
    private EventRepository eventRepository;
    
    @Autowired
    private UserSessionRepository sessionRepository;
    
    @Autowired
    private RealTimeMetricRepository realTimeMetricRepository;
    
    public Map<String, Object> getDashboardMetrics(String userId, LocalDate startDate, LocalDate endDate) {
        Map<String, Object> metrics = new HashMap<>();
        
        // Page views
        long pageViews = eventRepository.countByEventTypeAndTimestampBetween("page_view", 
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("page_views", pageViews);
        
        // Unique visitors
        long uniqueVisitors = sessionRepository.countDistinctUserIdByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("unique_visitors", uniqueVisitors);
        
        // Sessions
        long sessions = sessionRepository.countByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("sessions", sessions);
        
        // Bounce rate
        BigDecimal bounceRate = sessionRepository.getAverageBounceRateByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("bounce_rate", bounceRate);
        
        // Average session duration
        BigDecimal avgSessionDuration = sessionRepository.getAverageDurationByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("avg_session_duration", avgSessionDuration);
        
        // Conversion value
        BigDecimal conversionValue = sessionRepository.getTotalConversionValueByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
        metrics.put("conversion_value", conversionValue);
        
        return metrics;
    }
    
    public List<Map<String, Object>> getTopPages(String userId, LocalDate startDate, LocalDate endDate, int limit) {
        return eventRepository.findTopPagesByTimestampBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59), limit);
    }
    
    public List<Map<String, Object>> getTrafficSources(String userId, LocalDate startDate, LocalDate endDate) {
        return sessionRepository.getTrafficSourcesByStartTimeBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
    }
    
    public List<Map<String, Object>> getDeviceBreakdown(String userId, LocalDate startDate, LocalDate endDate) {
        return eventRepository.getDeviceBreakdownByTimestampBetween(
            startDate.atStartOfDay(), endDate.atTime(23, 59, 59));
    }
    
    public List<Map<String, Object>> getHourlyData(String userId, LocalDate date) {
        return eventRepository.getHourlyDataByDate(date);
    }
}

// Helper Classes
class BrowserInfo {
    private String browser;
    private String os;
    private String deviceType;
    
    // Getters and setters
    public String getBrowser() { return browser; }
    public void setBrowser(String browser) { this.browser = browser; }
    
    public String getOs() { return os; }
    public void setOs(String os) { this.os = os; }
    
    public String getDeviceType() { return deviceType; }
    public void setDeviceType(String deviceType) { this.deviceType = deviceType; }
}

class LocationInfo {
    private String country;
    private String city;
    
    // Getters and setters
    public String getCountry() { return country; }
    public void setCountry(String country) { this.country = country; }
    
    public String getCity() { return city; }
    public void setCity(String city) { this.city = city; }
}

class ReferrerInfo {
    private String source;
    private String medium;
    private String campaign;
    
    // Getters and setters
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
    
    public String getMedium() { return medium; }
    public void setMedium(String medium) { this.medium = medium; }
    
    public String getCampaign() { return campaign; }
    public void setCampaign(String campaign) { this.campaign = campaign; }
}

// Repository Interfaces
@Repository
public interface EventRepository extends JpaRepository<Event, String> {
    long countByEventTypeAndTimestampBetween(String eventType, LocalDateTime start, LocalDateTime end);
    
    @Query("SELECT e.pageUrl, COUNT(e) as views FROM Event e WHERE e.eventType = 'page_view' AND e.timestamp BETWEEN :start AND :end GROUP BY e.pageUrl ORDER BY views DESC")
    List<Object[]> findTopPagesByTimestampBetween(@Param("start") LocalDateTime start, @Param("end") LocalDateTime end, Pageable pageable);
    
    @Query("SELECT e.deviceType, COUNT(e) as count FROM Event e WHERE e.timestamp BETWEEN :start AND :end GROUP BY e.deviceType")
    List<Object[]> getDeviceBreakdownByTimestampBetween(@Param("start") LocalDateTime start, @Param("end") LocalDateTime end);
    
    @Query("SELECT EXTRACT(HOUR FROM e.timestamp) as hour, COUNT(e) as count FROM Event e WHERE DATE(e.timestamp) = :date GROUP BY hour ORDER BY hour")
    List<Object[]> getHourlyDataByDate(@Param("date") LocalDate date);
}

@Repository
public interface UserSessionRepository extends JpaRepository<UserSession, String> {
    long countDistinctUserIdByStartTimeBetween(LocalDateTime start, LocalDateTime end);
    long countByStartTimeBetween(LocalDateTime start, LocalDateTime end);
    BigDecimal getAverageBounceRateByStartTimeBetween(LocalDateTime start, LocalDateTime end);
    BigDecimal getAverageDurationByStartTimeBetween(LocalDateTime start, LocalDateTime end);
    BigDecimal getTotalConversionValueByStartTimeBetween(LocalDateTime start, LocalDateTime end);
    
    @Query("SELECT s.trafficSource, COUNT(s) as count FROM UserSession s WHERE s.startTime BETWEEN :start AND :end GROUP BY s.trafficSource")
    List<Object[]> getTrafficSourcesByStartTimeBetween(@Param("start") LocalDateTime start, @Param("end") LocalDateTime end);
}

@Repository
public interface RealTimeMetricRepository extends JpaRepository<RealTimeMetric, String> {
    List<RealTimeMetric> findByMetricNameAndTimestampAfter(String metricName, LocalDateTime timestamp);
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class AnalyticsController {
    
    @Autowired
    private EventCollectorService eventCollectorService;
    
    @Autowired
    private RealTimeAggregatorService realTimeAggregatorService;
    
    @Autowired
    private AnalyticsQueryService analyticsQueryService;
    
    @PostMapping("/events")
    public Map<String, String> trackEvent(@RequestBody Event event) {
        event.setId(UUID.randomUUID().toString());
        eventCollectorService.trackEvent(event);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "success");
        response.put("event_id", event.getId());
        return response;
    }
    
    @GetMapping("/realtime/metrics")
    public Map<String, Object> getRealTimeMetrics() {
        return realTimeAggregatorService.getRealTimeMetrics();
    }
    
    @GetMapping("/realtime/chart/{metric}")
    public List<Map<String, Object>> getRealTimeChartData(
            @PathVariable String metric,
            @RequestParam(defaultValue = "60") int minutes) {
        
        return realTimeAggregatorService.getRealTimeChartData(metric, minutes);
    }
    
    @GetMapping("/dashboard/metrics")
    public Map<String, Object> getDashboardMetrics(
            @RequestParam String userId,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        
        LocalDate start = LocalDate.parse(startDate);
        LocalDate end = LocalDate.parse(endDate);
        
        return analyticsQueryService.getDashboardMetrics(userId, start, end);
    }
    
    @GetMapping("/dashboard/top-pages")
    public List<Map<String, Object>> getTopPages(
            @RequestParam String userId,
            @RequestParam String startDate,
            @RequestParam String endDate,
            @RequestParam(defaultValue = "10") int limit) {
        
        LocalDate start = LocalDate.parse(startDate);
        LocalDate end = LocalDate.parse(endDate);
        
        return analyticsQueryService.getTopPages(userId, start, end, limit);
    }
    
    @GetMapping("/dashboard/traffic-sources")
    public List<Map<String, Object>> getTrafficSources(
            @RequestParam String userId,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        
        LocalDate start = LocalDate.parse(startDate);
        LocalDate end = LocalDate.parse(endDate);
        
        return analyticsQueryService.getTrafficSources(userId, start, end);
    }
    
    @GetMapping("/dashboard/device-breakdown")
    public List<Map<String, Object>> getDeviceBreakdown(
            @RequestParam String userId,
            @RequestParam String startDate,
            @RequestParam String endDate) {
        
        LocalDate start = LocalDate.parse(startDate);
        LocalDate end = LocalDate.parse(endDate);
        
        return analyticsQueryService.getDeviceBreakdown(userId, start, end);
    }
    
    @GetMapping("/dashboard/hourly-data")
    public List<Map<String, Object>> getHourlyData(
            @RequestParam String userId,
            @RequestParam String date) {
        
        LocalDate dateObj = LocalDate.parse(date);
        return analyticsQueryService.getHourlyData(userId, dateObj);
    }
}

// Main Application
@SpringBootApplication
@EnableScheduling
public class RealTimeAnalyticsApplication {
    public static void main(String[] args) {
        SpringApplication.run(RealTimeAnalyticsApplication.class, args);
    }
}
```

## Scalability Considerations

### Data Processing
- **Stream Processing**: Use Apache Kafka and Kafka Streams for real-time processing
- **Batch Processing**: Use Apache Spark for historical data analysis
- **Lambda Architecture**: Combine real-time and batch processing

### Storage Optimization
- **Columnar Storage**: Use ClickHouse for analytical queries
- **Data Partitioning**: Partition by date for better query performance
- **Data Compression**: Compress historical data to save storage

### Performance Optimization
- **Caching**: Cache frequently accessed metrics
- **Pre-aggregation**: Pre-calculate common metrics
- **Indexing**: Optimize database indexes for analytical queries

## Capacity Planning

### Assumptions
- 1M events per second
- 1B events per day
- 2 years data retention
- Average event size: 1KB

### Storage
- Daily events: 1B * 1KB = 1TB per day
- 2 years retention: 1TB * 730 = 730TB
- Aggregated data: 10% of raw data = 73TB
- Total: ~800TB

### Processing
- Real-time: 1M events/second
- Batch: 1B events/day
- Query load: 10K queries/second

### Servers
- Kafka brokers: 10+ instances
- Stream processors: 20+ instances
- ClickHouse nodes: 50+ instances
- API servers: 100+ instances
