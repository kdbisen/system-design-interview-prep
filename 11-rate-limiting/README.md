# 11. Rate Limiting System (Bonus)

## Problem Statement

Design a distributed rate limiting system that can:
- Limit requests per user/IP/API endpoint
- Support multiple rate limiting algorithms (Token Bucket, Sliding Window, Fixed Window)
- Scale across multiple servers
- Provide real-time rate limit status
- Handle burst traffic gracefully

## Requirements

### Functional Requirements
- Rate limit by user, IP, API endpoint, or custom key
- Support multiple algorithms (Token Bucket, Sliding Window, Fixed Window)
- Real-time rate limit checking
- Configurable rate limits per endpoint
- Rate limit headers in responses
- Admin interface for managing rate limits

### Non-Functional Requirements
- Sub-millisecond latency for rate limit checks
- High availability (99.99%)
- Handle 1M+ requests per second
- Support 10M+ unique keys
- Memory efficient storage
- Distributed across multiple servers

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client 1  │    │   Client 2  │    │   Client N  │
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
                    │  API        │
                    │  Gateway    │
                    └─────────────┘
                           │
                    ┌─────────────┐
                    │  Rate       │
                    │  Limiter    │
                    │  Service    │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Token       │  │  Sliding     │  │  Fixed       │
│  Bucket      │  │  Window      │  │  Window      │
│  Algorithm   │  │  Algorithm   │  │  Algorithm   │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Distributed │
                    │  Storage     │
                    │  (Redis)     │
                    └──────────────┘
```

## Low-Level Design

### Components

1. **Rate Limiter Service**: Core rate limiting logic
2. **Algorithm Implementations**: Token Bucket, Sliding Window, Fixed Window
3. **Distributed Storage**: Redis for storing rate limit counters
4. **Configuration Service**: Manage rate limit rules
5. **Monitoring Service**: Track rate limit metrics

### Database Schema

```sql
-- Rate limit rules
CREATE TABLE rate_limit_rules (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    key_type VARCHAR(20) NOT NULL, -- 'user', 'ip', 'endpoint', 'custom'
    key_pattern VARCHAR(200) NOT NULL,
    algorithm VARCHAR(20) NOT NULL, -- 'token_bucket', 'sliding_window', 'fixed_window'
    limit_value INT NOT NULL,
    window_size INT NOT NULL, -- in seconds
    burst_capacity INT, -- for token bucket
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_key_type (key_type),
    INDEX idx_is_active (is_active)
);

-- Rate limit violations
CREATE TABLE rate_limit_violations (
    id UUID PRIMARY KEY,
    rule_id UUID NOT NULL REFERENCES rate_limit_rules(id),
    key_value VARCHAR(200) NOT NULL,
    request_count INT NOT NULL,
    limit_value INT NOT NULL,
    violation_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    ip_address VARCHAR(45),
    user_agent TEXT,
    INDEX idx_rule_id (rule_id),
    INDEX idx_key_value (key_value),
    INDEX idx_violation_time (violation_time)
);

-- Rate limit metrics
CREATE TABLE rate_limit_metrics (
    id UUID PRIMARY KEY,
    rule_id UUID NOT NULL REFERENCES rate_limit_rules(id),
    key_value VARCHAR(200) NOT NULL,
    request_count INT NOT NULL,
    allowed_count INT NOT NULL,
    blocked_count INT NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_rule_id (rule_id),
    INDEX idx_key_value (key_value),
    INDEX idx_window_start (window_start)
);
```

## Implementation

### Rate Limiting Service

```java
package com.ratelimit.system;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.repository.query.Param;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Entity Classes
@Entity
@Table(name = "rate_limit_rules")
@EntityListeners(AuditingEntityListener.class)
public class RateLimitRule {
    @Id
    private String id;
    
    private String name;
    private String keyType; // 'user', 'ip', 'endpoint', 'custom'
    private String keyPattern;
    private String algorithm; // 'token_bucket', 'sliding_window', 'fixed_window'
    private int limitValue;
    private int windowSize; // in seconds
    private Integer burstCapacity; // for token bucket
    private boolean isActive = true;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public RateLimitRule() {}
    
    public RateLimitRule(String id, String name, String keyType, String algorithm, int limitValue, int windowSize) {
        this.id = id;
        this.name = name;
        this.keyType = keyType;
        this.algorithm = algorithm;
        this.limitValue = limitValue;
        this.windowSize = windowSize;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getKeyType() { return keyType; }
    public void setKeyType(String keyType) { this.keyType = keyType; }
    
    public String getKeyPattern() { return keyPattern; }
    public void setKeyPattern(String keyPattern) { this.keyPattern = keyPattern; }
    
    public String getAlgorithm() { return algorithm; }
    public void setAlgorithm(String algorithm) { this.algorithm = algorithm; }
    
    public int getLimitValue() { return limitValue; }
    public void setLimitValue(int limitValue) { this.limitValue = limitValue; }
    
    public int getWindowSize() { return windowSize; }
    public void setWindowSize(int windowSize) { this.windowSize = windowSize; }
    
    public Integer getBurstCapacity() { return burstCapacity; }
    public void setBurstCapacity(Integer burstCapacity) { this.burstCapacity = burstCapacity; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "rate_limit_violations")
@EntityListeners(AuditingEntityListener.class)
public class RateLimitViolation {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "rule_id", nullable = false)
    private RateLimitRule rule;
    
    private String keyValue;
    private int requestCount;
    private int limitValue;
    private String ipAddress;
    private String userAgent;
    
    @CreatedDate
    private LocalDateTime violationTime;
    
    // Constructors, getters, setters
    public RateLimitViolation() {}
    
    public RateLimitViolation(String id, RateLimitRule rule, String keyValue, int requestCount, int limitValue) {
        this.id = id;
        this.rule = rule;
        this.keyValue = keyValue;
        this.requestCount = requestCount;
        this.limitValue = limitValue;
        this.violationTime = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public RateLimitRule getRule() { return rule; }
    public void setRule(RateLimitRule rule) { this.rule = rule; }
    
    public String getKeyValue() { return keyValue; }
    public void setKeyValue(String keyValue) { this.keyValue = keyValue; }
    
    public int getRequestCount() { return requestCount; }
    public void setRequestCount(int requestCount) { this.requestCount = requestCount; }
    
    public int getLimitValue() { return limitValue; }
    public void setLimitValue(int limitValue) { this.limitValue = limitValue; }
    
    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }
    
    public String getUserAgent() { return userAgent; }
    public void setUserAgent(String userAgent) { this.userAgent = userAgent; }
    
    public LocalDateTime getViolationTime() { return violationTime; }
    public void setViolationTime(LocalDateTime violationTime) { this.violationTime = violationTime; }
}

// Rate Limiting Algorithms
public interface RateLimitAlgorithm {
    boolean isAllowed(String key, RateLimitRule rule);
    RateLimitResult checkLimit(String key, RateLimitRule rule);
}

public class RateLimitResult {
    private boolean allowed;
    private int remainingRequests;
    private long resetTime;
    private int retryAfter;
    
    public RateLimitResult(boolean allowed, int remainingRequests, long resetTime, int retryAfter) {
        this.allowed = allowed;
        this.remainingRequests = remainingRequests;
        this.resetTime = resetTime;
        this.retryAfter = retryAfter;
    }
    
    // Getters and setters
    public boolean isAllowed() { return allowed; }
    public void setAllowed(boolean allowed) { this.allowed = allowed; }
    
    public int getRemainingRequests() { return remainingRequests; }
    public void setRemainingRequests(int remainingRequests) { this.remainingRequests = remainingRequests; }
    
    public long getResetTime() { return resetTime; }
    public void setResetTime(long resetTime) { this.resetTime = resetTime; }
    
    public int getRetryAfter() { return retryAfter; }
    public void setRetryAfter(int retryAfter) { this.retryAfter = retryAfter; }
}

// Token Bucket Algorithm
@Component("tokenBucket")
public class TokenBucketAlgorithm implements RateLimitAlgorithm {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private final String TOKEN_BUCKET_SCRIPT = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local tokens = tonumber(ARGV[2])
        local interval = tonumber(ARGV[3])
        local now = tonumber(ARGV[4])
        
        local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
        local current_tokens = tonumber(bucket[1]) or capacity
        local last_refill = tonumber(bucket[2]) or now
        
        local time_passed = now - last_refill
        local tokens_to_add = math.floor(time_passed / interval) * tokens
        current_tokens = math.min(capacity, current_tokens + tokens_to_add)
        
        if current_tokens >= 1 then
            current_tokens = current_tokens - 1
            redis.call('HMSET', key, 'tokens', current_tokens, 'last_refill', now)
            redis.call('EXPIRE', key, 3600)
            return {1, current_tokens, now + interval}
        else
            redis.call('HMSET', key, 'tokens', current_tokens, 'last_refill', now)
            redis.call('EXPIRE', key, 3600)
            return {0, current_tokens, now + interval}
        end
        """;
    
    @Override
    public boolean isAllowed(String key, RateLimitRule rule) {
        RateLimitResult result = checkLimit(key, rule);
        return result.isAllowed();
    }
    
    @Override
    public RateLimitResult checkLimit(String key, RateLimitRule rule) {
        String redisKey = "rate_limit:token_bucket:" + key;
        int capacity = rule.getBurstCapacity() != null ? rule.getBurstCapacity() : rule.getLimitValue();
        int tokens = rule.getLimitValue();
        int interval = 1; // 1 second
        long now = System.currentTimeMillis() / 1000;
        
        List<Object> result = redisTemplate.execute(
            RedisScript.of(TOKEN_BUCKET_SCRIPT, List.class),
            List.of(redisKey),
            String.valueOf(capacity),
            String.valueOf(tokens),
            String.valueOf(interval),
            String.valueOf(now)
        );
        
        boolean allowed = ((Number) result.get(0)).intValue() == 1;
        int remaining = ((Number) result.get(1)).intValue();
        long resetTime = ((Number) result.get(2)).longValue();
        
        return new RateLimitResult(allowed, remaining, resetTime, allowed ? 0 : 1);
    }
}

// Sliding Window Algorithm
@Component("slidingWindow")
public class SlidingWindowAlgorithm implements RateLimitAlgorithm {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private final String SLIDING_WINDOW_SCRIPT = """
        local key = KEYS[1]
        local window_size = tonumber(ARGV[1])
        local limit = tonumber(ARGV[2])
        local now = tonumber(ARGV[3])
        
        local window_start = now - window_size
        redis.call('ZREMRANGEBYSCORE', key, 0, window_start)
        
        local current_count = redis.call('ZCARD', key)
        
        if current_count < limit then
            redis.call('ZADD', key, now, now .. ':' .. math.random())
            redis.call('EXPIRE', key, window_size)
            return {1, limit - current_count - 1, now + window_size}
        else
            redis.call('EXPIRE', key, window_size)
            return {0, 0, now + window_size}
        end
        """;
    
    @Override
    public boolean isAllowed(String key, RateLimitRule rule) {
        RateLimitResult result = checkLimit(key, rule);
        return result.isAllowed();
    }
    
    @Override
    public RateLimitResult checkLimit(String key, RateLimitRule rule) {
        String redisKey = "rate_limit:sliding_window:" + key;
        int windowSize = rule.getWindowSize();
        int limit = rule.getLimitValue();
        long now = System.currentTimeMillis() / 1000;
        
        List<Object> result = redisTemplate.execute(
            RedisScript.of(SLIDING_WINDOW_SCRIPT, List.class),
            List.of(redisKey),
            String.valueOf(windowSize),
            String.valueOf(limit),
            String.valueOf(now)
        );
        
        boolean allowed = ((Number) result.get(0)).intValue() == 1;
        int remaining = ((Number) result.get(1)).intValue();
        long resetTime = ((Number) result.get(2)).longValue();
        
        return new RateLimitResult(allowed, remaining, resetTime, allowed ? 0 : 1);
    }
}

// Fixed Window Algorithm
@Component("fixedWindow")
public class FixedWindowAlgorithm implements RateLimitAlgorithm {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private final String FIXED_WINDOW_SCRIPT = """
        local key = KEYS[1]
        local window_size = tonumber(ARGV[1])
        local limit = tonumber(ARGV[2])
        local now = tonumber(ARGV[3])
        
        local window_start = math.floor(now / window_size) * window_size
        local window_key = key .. ':' .. window_start
        
        local current_count = tonumber(redis.call('GET', window_key) or '0')
        
        if current_count < limit then
            redis.call('INCR', window_key)
            redis.call('EXPIRE', window_key, window_size)
            return {1, limit - current_count - 1, window_start + window_size}
        else
            redis.call('EXPIRE', window_key, window_size)
            return {0, 0, window_start + window_size}
        end
        """;
    
    @Override
    public boolean isAllowed(String key, RateLimitRule rule) {
        RateLimitResult result = checkLimit(key, rule);
        return result.isAllowed();
    }
    
    @Override
    public RateLimitResult checkLimit(String key, RateLimitRule rule) {
        String redisKey = "rate_limit:fixed_window:" + key;
        int windowSize = rule.getWindowSize();
        int limit = rule.getLimitValue();
        long now = System.currentTimeMillis() / 1000;
        
        List<Object> result = redisTemplate.execute(
            RedisScript.of(FIXED_WINDOW_SCRIPT, List.class),
            List.of(redisKey),
            String.valueOf(windowSize),
            String.valueOf(limit),
            String.valueOf(now)
        );
        
        boolean allowed = ((Number) result.get(0)).intValue() == 1;
        int remaining = ((Number) result.get(1)).intValue();
        long resetTime = ((Number) result.get(2)).longValue();
        
        return new RateLimitResult(allowed, remaining, resetTime, allowed ? 0 : 1);
    }
}

// Service Classes
@Service
public class RateLimitService {
    
    @Autowired
    private RateLimitRuleRepository ruleRepository;
    
    @Autowired
    private RateLimitViolationRepository violationRepository;
    
    @Autowired
    private Map<String, RateLimitAlgorithm> algorithms;
    
    public RateLimitResult checkRateLimit(String key, String keyType, String endpoint) {
        // Find applicable rules
        List<RateLimitRule> rules = ruleRepository.findByKeyTypeAndIsActiveTrue(keyType);
        
        for (RateLimitRule rule : rules) {
            // Check if rule applies to this endpoint
            if (rule.getKeyPattern() != null && !endpoint.matches(rule.getKeyPattern())) {
                continue;
            }
            
            RateLimitAlgorithm algorithm = algorithms.get(rule.getAlgorithm());
            if (algorithm == null) {
                continue;
            }
            
            RateLimitResult result = algorithm.checkLimit(key, rule);
            
            if (!result.isAllowed()) {
                // Log violation
                logViolation(rule, key, result);
                return result;
            }
        }
        
        // All rules passed
        return new RateLimitResult(true, Integer.MAX_VALUE, 0, 0);
    }
    
    public RateLimitRule createRule(String name, String keyType, String algorithm, 
                                   int limitValue, int windowSize, Integer burstCapacity) {
        RateLimitRule rule = new RateLimitRule();
        rule.setId(UUID.randomUUID().toString());
        rule.setName(name);
        rule.setKeyType(keyType);
        rule.setAlgorithm(algorithm);
        rule.setLimitValue(limitValue);
        rule.setWindowSize(windowSize);
        rule.setBurstCapacity(burstCapacity);
        
        return ruleRepository.save(rule);
    }
    
    public List<RateLimitRule> getActiveRules() {
        return ruleRepository.findByIsActiveTrue();
    }
    
    public RateLimitRule updateRule(String ruleId, String name, int limitValue, int windowSize) {
        RateLimitRule rule = ruleRepository.findById(ruleId)
            .orElseThrow(() -> new RuntimeException("Rule not found"));
        
        rule.setName(name);
        rule.setLimitValue(limitValue);
        rule.setWindowSize(windowSize);
        
        return ruleRepository.save(rule);
    }
    
    public void deleteRule(String ruleId) {
        RateLimitRule rule = ruleRepository.findById(ruleId)
            .orElseThrow(() -> new RuntimeException("Rule not found"));
        
        rule.setActive(false);
        ruleRepository.save(rule);
    }
    
    public List<RateLimitViolation> getViolations(String ruleId, LocalDateTime startTime, LocalDateTime endTime) {
        if (ruleId != null) {
            return violationRepository.findByRuleIdAndViolationTimeBetween(ruleId, startTime, endTime);
        } else {
            return violationRepository.findByViolationTimeBetween(startTime, endTime);
        }
    }
    
    private void logViolation(RateLimitRule rule, String key, RateLimitResult result) {
        RateLimitViolation violation = new RateLimitViolation();
        violation.setId(UUID.randomUUID().toString());
        violation.setRule(rule);
        violation.setKeyValue(key);
        violation.setRequestCount(result.getRemainingRequests() + 1);
        violation.setLimitValue(rule.getLimitValue());
        
        violationRepository.save(violation);
    }
}

@Service
public class RateLimitMiddleware {
    
    @Autowired
    private RateLimitService rateLimitService;
    
    public boolean checkRequest(HttpServletRequest request, String endpoint) {
        String key = extractKey(request);
        String keyType = determineKeyType(request);
        
        RateLimitResult result = rateLimitService.checkRateLimit(key, keyType, endpoint);
        
        // Add rate limit headers
        addRateLimitHeaders(request, result);
        
        return result.isAllowed();
    }
    
    private String extractKey(HttpServletRequest request) {
        // Extract key based on different strategies
        String userId = request.getHeader("X-User-ID");
        if (userId != null) {
            return "user:" + userId;
        }
        
        String apiKey = request.getHeader("X-API-Key");
        if (apiKey != null) {
            return "api:" + apiKey;
        }
        
        String ipAddress = getClientIpAddress(request);
        return "ip:" + ipAddress;
    }
    
    private String determineKeyType(HttpServletRequest request) {
        if (request.getHeader("X-User-ID") != null) {
            return "user";
        }
        if (request.getHeader("X-API-Key") != null) {
            return "api";
        }
        return "ip";
    }
    
    private String getClientIpAddress(HttpServletRequest request) {
        String xForwardedFor = request.getHeader("X-Forwarded-For");
        if (xForwardedFor != null && !xForwardedFor.isEmpty()) {
            return xForwardedFor.split(",")[0].trim();
        }
        
        String xRealIp = request.getHeader("X-Real-IP");
        if (xRealIp != null && !xRealIp.isEmpty()) {
            return xRealIp;
        }
        
        return request.getRemoteAddr();
    }
    
    private void addRateLimitHeaders(HttpServletRequest request, RateLimitResult result) {
        HttpServletResponse response = ((ServletRequestAttributes) RequestContextHolder.currentRequestAttributes()).getResponse();
        
        response.setHeader("X-RateLimit-Limit", String.valueOf(result.getRemainingRequests()));
        response.setHeader("X-RateLimit-Remaining", String.valueOf(result.getRemainingRequests()));
        response.setHeader("X-RateLimit-Reset", String.valueOf(result.getResetTime()));
        
        if (!result.isAllowed()) {
            response.setHeader("Retry-After", String.valueOf(result.getRetryAfter()));
        }
    }
}

// Repository Interfaces
@Repository
public interface RateLimitRuleRepository extends JpaRepository<RateLimitRule, String> {
    List<RateLimitRule> findByKeyTypeAndIsActiveTrue(String keyType);
    List<RateLimitRule> findByIsActiveTrue();
}

@Repository
public interface RateLimitViolationRepository extends JpaRepository<RateLimitViolation, String> {
    List<RateLimitViolation> findByRuleIdAndViolationTimeBetween(String ruleId, LocalDateTime startTime, LocalDateTime endTime);
    List<RateLimitViolation> findByViolationTimeBetween(LocalDateTime startTime, LocalDateTime endTime);
}

// REST Controller
@RestController
@RequestMapping("/api/v1/rate-limit")
public class RateLimitController {
    
    @Autowired
    private RateLimitService rateLimitService;
    
    @PostMapping("/rules")
    public RateLimitRule createRule(@RequestBody Map<String, Object> request) {
        String name = (String) request.get("name");
        String keyType = (String) request.get("key_type");
        String algorithm = (String) request.get("algorithm");
        int limitValue = ((Number) request.get("limit_value")).intValue();
        int windowSize = ((Number) request.get("window_size")).intValue();
        Integer burstCapacity = request.containsKey("burst_capacity") ? 
            ((Number) request.get("burst_capacity")).intValue() : null;
        
        return rateLimitService.createRule(name, keyType, algorithm, limitValue, windowSize, burstCapacity);
    }
    
    @GetMapping("/rules")
    public List<RateLimitRule> getActiveRules() {
        return rateLimitService.getActiveRules();
    }
    
    @PutMapping("/rules/{ruleId}")
    public RateLimitRule updateRule(@PathVariable String ruleId, @RequestBody Map<String, Object> request) {
        String name = (String) request.get("name");
        int limitValue = ((Number) request.get("limit_value")).intValue();
        int windowSize = ((Number) request.get("window_size")).intValue();
        
        return rateLimitService.updateRule(ruleId, name, limitValue, windowSize);
    }
    
    @DeleteMapping("/rules/{ruleId}")
    public void deleteRule(@PathVariable String ruleId) {
        rateLimitService.deleteRule(ruleId);
    }
    
    @GetMapping("/violations")
    public List<RateLimitViolation> getViolations(
            @RequestParam(required = false) String ruleId,
            @RequestParam String startTime,
            @RequestParam String endTime) {
        
        LocalDateTime start = LocalDateTime.parse(startTime);
        LocalDateTime end = LocalDateTime.parse(endTime);
        
        return rateLimitService.getViolations(ruleId, start, end);
    }
    
    @GetMapping("/check")
    public Map<String, Object> checkRateLimit(
            @RequestParam String key,
            @RequestParam String keyType,
            @RequestParam String endpoint) {
        
        RateLimitResult result = rateLimitService.checkRateLimit(key, keyType, endpoint);
        
        Map<String, Object> response = new HashMap<>();
        response.put("allowed", result.isAllowed());
        response.put("remaining_requests", result.getRemainingRequests());
        response.put("reset_time", result.getResetTime());
        response.put("retry_after", result.getRetryAfter());
        
        return response;
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class RateLimitApplication {
    public static void main(String[] args) {
        SpringApplication.run(RateLimitApplication.class, args);
    }
}
```

## Scalability Considerations

### Algorithm Selection
- **Token Bucket**: Best for burst traffic, allows short bursts
- **Sliding Window**: Most accurate, smooth rate limiting
- **Fixed Window**: Simple, but can have boundary effects

### Distributed Implementation
- **Redis Clustering**: Use Redis cluster for high availability
- **Consistent Hashing**: Distribute keys across Redis nodes
- **Lua Scripts**: Atomic operations for rate limit checks

### Performance Optimization
- **Connection Pooling**: Reuse Redis connections
- **Local Caching**: Cache rate limit rules locally
- **Batch Operations**: Batch Redis operations when possible

## Capacity Planning

### Assumptions
- 1M requests per second
- 10M unique keys
- Average key size: 100 bytes
- Rate limit check latency: <1ms

### Storage
- Redis memory: 10M * 100 bytes = 1GB
- Database storage: 1M violations/day * 1KB = 1GB/day
- Total: ~1GB + 1GB/day

### Servers
- Redis nodes: 3-5 instances
- API servers: 10-20 instances
- Database: 1 master + 2 read replicas
