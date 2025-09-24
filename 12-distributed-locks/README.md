# 12. Distributed Lock System (Bonus)

## Problem Statement

Design a distributed lock system that can:
- Provide mutual exclusion across multiple servers
- Handle lock acquisition, release, and renewal
- Support different lock types (exclusive, shared, reentrant)
- Handle server failures gracefully
- Prevent deadlocks and ensure fairness

## Requirements

### Functional Requirements
- Acquire and release distributed locks
- Support exclusive and shared locks
- Lock timeout and automatic release
- Lock renewal for long-running operations
- Deadlock detection and prevention
- Fair lock acquisition (FIFO)

### Non-Functional Requirements
- Sub-millisecond lock acquisition
- High availability (99.99%)
- Handle 100K+ concurrent lock requests
- Automatic cleanup of expired locks
- Support for multiple lock namespaces

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Service 1 │    │   Service 2 │    │   Service N │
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
                    │  Lock       │
                    │  Manager    │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Lock        │  │  Lock        │  │  Lock        │
│  Acquisition │  │  Renewal     │  │  Release     │
│  Service     │  │  Service     │  │  Service     │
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

## Implementation

### Distributed Lock Service

```java
package com.locks.distributed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.*;
import java.time.LocalDateTime;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Lock Types
public enum LockType {
    EXCLUSIVE,  // Only one holder
    SHARED,     // Multiple holders allowed
    REENTRANT   // Same holder can acquire multiple times
}

// Lock Information
public class LockInfo {
    private String lockName;
    private String holderId;
    private LockType lockType;
    private long expirationTime;
    private int count; // For reentrant locks
    private LocalDateTime acquiredAt;
    
    public LockInfo(String lockName, String holderId, LockType lockType, long expirationTime) {
        this.lockName = lockName;
        this.holderId = holderId;
        this.lockType = lockType;
        this.expirationTime = expirationTime;
        this.count = 1;
        this.acquiredAt = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getLockName() { return lockName; }
    public void setLockName(String lockName) { this.lockName = lockName; }
    
    public String getHolderId() { return holderId; }
    public void setHolderId(String holderId) { this.holderId = holderId; }
    
    public LockType getLockType() { return lockType; }
    public void setLockType(LockType lockType) { this.lockType = lockType; }
    
    public long getExpirationTime() { return expirationTime; }
    public void setExpirationTime(long expirationTime) { this.expirationTime = expirationTime; }
    
    public int getCount() { return count; }
    public void setCount(int count) { this.count = count; }
    
    public LocalDateTime getAcquiredAt() { return acquiredAt; }
    public void setAcquiredAt(LocalDateTime acquiredAt) { this.acquiredAt = acquiredAt; }
    
    public boolean isExpired() {
        return System.currentTimeMillis() > expirationTime;
    }
}

// Lock Result
public class LockResult {
    private boolean acquired;
    private String lockId;
    private long expirationTime;
    private String errorMessage;
    
    public LockResult(boolean acquired, String lockId, long expirationTime, String errorMessage) {
        this.acquired = acquired;
        this.lockId = lockId;
        this.expirationTime = expirationTime;
        this.errorMessage = errorMessage;
    }
    
    // Getters and setters
    public boolean isAcquired() { return acquired; }
    public void setAcquired(boolean acquired) { this.acquired = acquired; }
    
    public String getLockId() { return lockId; }
    public void setLockId(String lockId) { this.lockId = lockId; }
    
    public long getExpirationTime() { return expirationTime; }
    public void setExpirationTime(long expirationTime) { this.expirationTime = expirationTime; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
}

// Distributed Lock Service
@Service
public class DistributedLockService {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private final Map<String, LockInfo> localLocks = new ConcurrentHashMap<>();
    private final AtomicLong lockCounter = new AtomicLong(0);
    
    // Lua script for exclusive lock acquisition
    private final String EXCLUSIVE_LOCK_SCRIPT = """
        local lock_key = KEYS[1]
        local holder_id = ARGV[1]
        local expiration_time = ARGV[2]
        local current_time = ARGV[3]
        
        local existing_lock = redis.call('HGETALL', lock_key)
        if #existing_lock == 0 then
            redis.call('HMSET', lock_key, 'holder_id', holder_id, 'expiration_time', expiration_time, 'count', 1)
            redis.call('EXPIRE', lock_key, 30)
            return {1, expiration_time}
        else
            local existing_holder = existing_lock[2]
            local existing_expiration = tonumber(existing_lock[4])
            
            if existing_holder == holder_id then
                local count = tonumber(existing_lock[6]) or 1
                redis.call('HMSET', lock_key, 'expiration_time', expiration_time, 'count', count + 1)
                redis.call('EXPIRE', lock_key, 30)
                return {1, expiration_time}
            elseif tonumber(current_time) > existing_expiration then
                redis.call('DEL', lock_key)
                redis.call('HMSET', lock_key, 'holder_id', holder_id, 'expiration_time', expiration_time, 'count', 1)
                redis.call('EXPIRE', lock_key, 30)
                return {1, expiration_time}
            else
                return {0, existing_expiration}
            end
        end
        """;
    
    // Lua script for shared lock acquisition
    private final String SHARED_LOCK_SCRIPT = """
        local lock_key = KEYS[1]
        local holder_id = ARGV[1]
        local expiration_time = ARGV[2]
        local current_time = ARGV[3]
        
        local existing_lock = redis.call('HGETALL', lock_key)
        if #existing_lock == 0 then
            redis.call('HMSET', lock_key, 'holder_id', holder_id, 'expiration_time', expiration_time, 'count', 1, 'type', 'shared')
            redis.call('EXPIRE', lock_key, 30)
            return {1, expiration_time}
        else
            local existing_holder = existing_lock[2]
            local existing_expiration = tonumber(existing_lock[4])
            local lock_type = existing_lock[8] or 'exclusive'
            
            if lock_type == 'shared' and existing_holder == holder_id then
                local count = tonumber(existing_lock[6]) or 1
                redis.call('HMSET', lock_key, 'expiration_time', expiration_time, 'count', count + 1)
                redis.call('EXPIRE', lock_key, 30)
                return {1, expiration_time}
            elseif lock_type == 'shared' and tonumber(current_time) <= existing_expiration then
                redis.call('HSET', lock_key, holder_id .. '_expiration', expiration_time)
                redis.call('EXPIRE', lock_key, 30)
                return {1, expiration_time}
            elseif tonumber(current_time) > existing_expiration then
                redis.call('DEL', lock_key)
                redis.call('HMSET', lock_key, 'holder_id', holder_id, 'expiration_time', expiration_time, 'count', 1, 'type', 'shared')
                redis.call('EXPIRE', lock_key, 30)
                return {1, expiration_time}
            else
                return {0, existing_expiration}
            end
        end
        """;
    
    // Lua script for lock release
    private final String RELEASE_LOCK_SCRIPT = """
        local lock_key = KEYS[1]
        local holder_id = ARGV[1]
        
        local existing_lock = redis.call('HGETALL', lock_key)
        if #existing_lock == 0 then
            return {0, 'Lock not found'}
        end
        
        local existing_holder = existing_lock[2]
        local lock_type = existing_lock[8] or 'exclusive'
        
        if existing_holder == holder_id then
            local count = tonumber(existing_lock[6]) or 1
            if count > 1 then
                redis.call('HMSET', lock_key, 'count', count - 1)
                redis.call('EXPIRE', lock_key, 30)
                return {1, 'Lock count decremented'}
            else
                redis.call('DEL', lock_key)
                return {1, 'Lock released'}
            end
        elseif lock_type == 'shared' then
            redis.call('HDEL', lock_key, holder_id .. '_expiration')
            local remaining_holders = redis.call('HKEYS', lock_key)
            if #remaining_holders == 0 then
                redis.call('DEL', lock_key)
            end
            return {1, 'Shared lock released'}
        else
            return {0, 'Not lock holder'}
        end
        """;
    
    // Lua script for lock renewal
    private final String RENEW_LOCK_SCRIPT = """
        local lock_key = KEYS[1]
        local holder_id = ARGV[1]
        local new_expiration_time = ARGV[2]
        local current_time = ARGV[3]
        
        local existing_lock = redis.call('HGETALL', lock_key)
        if #existing_lock == 0 then
            return {0, 'Lock not found'}
        end
        
        local existing_holder = existing_lock[2]
        local existing_expiration = tonumber(existing_lock[4])
        
        if existing_holder == holder_id and tonumber(current_time) <= existing_expiration then
            redis.call('HMSET', lock_key, 'expiration_time', new_expiration_time)
            redis.call('EXPIRE', lock_key, 30)
            return {1, new_expiration_time}
        else
            return {0, 'Cannot renew lock'}
        end
        """;
    
    public LockResult acquireLock(String lockName, String holderId, LockType lockType, long timeoutMs) {
        String lockKey = "distributed_lock:" + lockName;
        String lockId = generateLockId();
        long expirationTime = System.currentTimeMillis() + timeoutMs;
        long currentTime = System.currentTimeMillis();
        
        try {
            List<Object> result;
            
            if (lockType == LockType.EXCLUSIVE || lockType == LockType.REENTRANT) {
                result = redisTemplate.execute(
                    RedisScript.of(EXCLUSIVE_LOCK_SCRIPT, List.class),
                    List.of(lockKey),
                    holderId,
                    String.valueOf(expirationTime),
                    String.valueOf(currentTime)
                );
            } else {
                result = redisTemplate.execute(
                    RedisScript.of(SHARED_LOCK_SCRIPT, List.class),
                    List.of(lockKey),
                    holderId,
                    String.valueOf(expirationTime),
                    String.valueOf(currentTime)
                );
            }
            
            boolean acquired = ((Number) result.get(0)).intValue() == 1;
            long actualExpirationTime = ((Number) result.get(1)).longValue();
            
            if (acquired) {
                // Store locally for tracking
                LockInfo lockInfo = new LockInfo(lockName, holderId, lockType, actualExpirationTime);
                localLocks.put(lockId, lockInfo);
                
                return new LockResult(true, lockId, actualExpirationTime, null);
            } else {
                return new LockResult(false, null, actualExpirationTime, "Lock acquisition failed");
            }
            
        } catch (Exception e) {
            return new LockResult(false, null, 0, "Error acquiring lock: " + e.getMessage());
        }
    }
    
    public boolean releaseLock(String lockId) {
        LockInfo lockInfo = localLocks.get(lockId);
        if (lockInfo == null) {
            return false;
        }
        
        String lockKey = "distributed_lock:" + lockInfo.getLockName();
        
        try {
            List<Object> result = redisTemplate.execute(
                RedisScript.of(RELEASE_LOCK_SCRIPT, List.class),
                List.of(lockKey),
                lockInfo.getHolderId()
            );
            
            boolean released = ((Number) result.get(0)).intValue() == 1;
            
            if (released) {
                localLocks.remove(lockId);
            }
            
            return released;
            
        } catch (Exception e) {
            return false;
        }
    }
    
    public boolean renewLock(String lockId, long timeoutMs) {
        LockInfo lockInfo = localLocks.get(lockId);
        if (lockInfo == null) {
            return false;
        }
        
        String lockKey = "distributed_lock:" + lockInfo.getLockName();
        long newExpirationTime = System.currentTimeMillis() + timeoutMs;
        long currentTime = System.currentTimeMillis();
        
        try {
            List<Object> result = redisTemplate.execute(
                RedisScript.of(RENEW_LOCK_SCRIPT, List.class),
                List.of(lockKey),
                lockInfo.getHolderId(),
                String.valueOf(newExpirationTime),
                String.valueOf(currentTime)
            );
            
            boolean renewed = ((Number) result.get(0)).intValue() == 1;
            
            if (renewed) {
                lockInfo.setExpirationTime(newExpirationTime);
            }
            
            return renewed;
            
        } catch (Exception e) {
            return false;
        }
    }
    
    public boolean isLockHeld(String lockId) {
        LockInfo lockInfo = localLocks.get(lockId);
        if (lockInfo == null) {
            return false;
        }
        
        return !lockInfo.isExpired();
    }
    
    public List<LockInfo> getActiveLocks() {
        return new ArrayList<>(localLocks.values());
    }
    
    @Scheduled(fixedDelay = 10000) // Every 10 seconds
    public void cleanupExpiredLocks() {
        localLocks.entrySet().removeIf(entry -> entry.getValue().isExpired());
    }
    
    private String generateLockId() {
        return "lock_" + lockCounter.incrementAndGet() + "_" + System.currentTimeMillis();
    }
}

// Lock Manager for higher-level operations
@Service
public class LockManager {
    
    @Autowired
    private DistributedLockService lockService;
    
    public <T> T executeWithLock(String lockName, String holderId, LockType lockType, 
                               long timeoutMs, LockOperation<T> operation) {
        LockResult result = lockService.acquireLock(lockName, holderId, lockType, timeoutMs);
        
        if (!result.isAcquired()) {
            throw new RuntimeException("Failed to acquire lock: " + result.getErrorMessage());
        }
        
        try {
            return operation.execute();
        } finally {
            lockService.releaseLock(result.getLockId());
        }
    }
    
    public <T> T executeWithLockRenewal(String lockName, String holderId, LockType lockType, 
                                       long timeoutMs, long renewalIntervalMs, LockOperation<T> operation) {
        LockResult result = lockService.acquireLock(lockName, holderId, lockType, timeoutMs);
        
        if (!result.isAcquired()) {
            throw new RuntimeException("Failed to acquire lock: " + result.getErrorMessage());
        }
        
        // Start renewal task
        LockRenewalTask renewalTask = new LockRenewalTask(lockService, result.getLockId(), renewalIntervalMs);
        renewalTask.start();
        
        try {
            return operation.execute();
        } finally {
            renewalTask.stop();
            lockService.releaseLock(result.getLockId());
        }
    }
    
    @FunctionalInterface
    public interface LockOperation<T> {
        T execute();
    }
}

// Lock Renewal Task
class LockRenewalTask {
    private final DistributedLockService lockService;
    private final String lockId;
    private final long renewalIntervalMs;
    private volatile boolean running = false;
    private Thread renewalThread;
    
    public LockRenewalTask(DistributedLockService lockService, String lockId, long renewalIntervalMs) {
        this.lockService = lockService;
        this.lockId = lockId;
        this.renewalIntervalMs = renewalIntervalMs;
    }
    
    public void start() {
        running = true;
        renewalThread = new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(renewalIntervalMs);
                    if (running) {
                        lockService.renewLock(lockId, renewalIntervalMs * 2);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        renewalThread.start();
    }
    
    public void stop() {
        running = false;
        if (renewalThread != null) {
            renewalThread.interrupt();
        }
    }
}

// Deadlock Detection Service
@Service
public class DeadlockDetectionService {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private final String DEADLOCK_DETECTION_SCRIPT = """
        local wait_for_key = KEYS[1]
        local holder_key = KEYS[2]
        
        local wait_for = redis.call('HGETALL', wait_for_key)
        local holder = redis.call('HGETALL', holder_key)
        
        if #wait_for == 0 or #holder == 0 then
            return {0, 'No deadlock'}
        end
        
        local wait_for_holder = wait_for[2]
        local holder_holder = holder[2]
        
        if wait_for_holder == holder_holder then
            return {1, 'Deadlock detected'}
        else
            return {0, 'No deadlock'}
        end
        """;
    
    public boolean detectDeadlock(String lockName1, String lockName2) {
        String waitForKey = "distributed_lock:" + lockName1;
        String holderKey = "distributed_lock:" + lockName2;
        
        try {
            List<Object> result = redisTemplate.execute(
                RedisScript.of(DEADLOCK_DETECTION_SCRIPT, List.class),
                List.of(waitForKey, holderKey)
            );
            
            return ((Number) result.get(0)).intValue() == 1;
            
        } catch (Exception e) {
            return false;
        }
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1/locks")
public class LockController {
    
    @Autowired
    private DistributedLockService lockService;
    
    @Autowired
    private LockManager lockManager;
    
    @PostMapping("/acquire")
    public LockResult acquireLock(@RequestBody Map<String, Object> request) {
        String lockName = (String) request.get("lock_name");
        String holderId = (String) request.get("holder_id");
        String lockTypeStr = (String) request.getOrDefault("lock_type", "EXCLUSIVE");
        long timeoutMs = ((Number) request.getOrDefault("timeout_ms", 30000)).longValue();
        
        LockType lockType = LockType.valueOf(lockTypeStr.toUpperCase());
        
        return lockService.acquireLock(lockName, holderId, lockType, timeoutMs);
    }
    
    @PostMapping("/release")
    public Map<String, Object> releaseLock(@RequestBody Map<String, String> request) {
        String lockId = request.get("lock_id");
        
        boolean released = lockService.releaseLock(lockId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("released", released);
        return response;
    }
    
    @PostMapping("/renew")
    public Map<String, Object> renewLock(@RequestBody Map<String, Object> request) {
        String lockId = (String) request.get("lock_id");
        long timeoutMs = ((Number) request.getOrDefault("timeout_ms", 30000)).longValue();
        
        boolean renewed = lockService.renewLock(lockId, timeoutMs);
        
        Map<String, Object> response = new HashMap<>();
        response.put("renewed", renewed);
        return response;
    }
    
    @GetMapping("/status/{lockId}")
    public Map<String, Object> getLockStatus(@PathVariable String lockId) {
        boolean held = lockService.isLockHeld(lockId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("held", held);
        return response;
    }
    
    @GetMapping("/active")
    public List<LockInfo> getActiveLocks() {
        return lockService.getActiveLocks();
    }
    
    @PostMapping("/execute")
    public Map<String, Object> executeWithLock(@RequestBody Map<String, Object> request) {
        String lockName = (String) request.get("lock_name");
        String holderId = (String) request.get("holder_id");
        String lockTypeStr = (String) request.getOrDefault("lock_type", "EXCLUSIVE");
        long timeoutMs = ((Number) request.getOrDefault("timeout_ms", 30000)).longValue();
        String operation = (String) request.get("operation");
        
        LockType lockType = LockType.valueOf(lockTypeStr.toUpperCase());
        
        try {
            String result = lockManager.executeWithLock(lockName, holderId, lockType, timeoutMs, () -> {
                // Simulate operation
                return "Operation completed: " + operation;
            });
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("result", result);
            return response;
            
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", e.getMessage());
            return response;
        }
    }
}

// Main Application
@SpringBootApplication
@EnableScheduling
public class DistributedLockApplication {
    public static void main(String[] args) {
        SpringApplication.run(DistributedLockApplication.class, args);
    }
}
```

## Scalability Considerations

### Lock Storage
- **Redis Clustering**: Use Redis cluster for high availability
- **Consistent Hashing**: Distribute locks across Redis nodes
- **Memory Optimization**: Use efficient data structures

### Performance Optimization
- **Lua Scripts**: Atomic operations for lock management
- **Connection Pooling**: Reuse Redis connections
- **Local Caching**: Cache lock information locally

### Deadlock Prevention
- **Timeout Mechanisms**: Automatic lock expiration
- **Lock Ordering**: Consistent lock acquisition order
- **Deadlock Detection**: Monitor for circular dependencies

## Capacity Planning

### Assumptions
- 100K concurrent lock requests
- Average lock duration: 5 seconds
- 1M unique lock names
- Lock check latency: <1ms

### Storage
- Redis memory: 1M * 200 bytes = 200MB
- Lock metadata: 100K * 1KB = 100MB
- Total: ~300MB

### Servers
- Redis nodes: 3-5 instances
- API servers: 10-20 instances
- Lock managers: 5-10 instances
