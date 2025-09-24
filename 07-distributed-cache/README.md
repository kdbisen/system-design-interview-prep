# 7. Distributed Cache System (Redis Cluster)

## Problem Statement

Design a distributed cache system like Redis Cluster that supports:
- High-performance key-value storage
- Data replication and sharding
- Automatic failover and recovery
- Memory management and eviction policies
- Pub/Sub messaging
- Persistence options

## Requirements

### Functional Requirements
- Key-value operations (GET, SET, DELETE)
- Data expiration and TTL
- Atomic operations and transactions
- Pub/Sub messaging
- Data persistence (RDB, AOF)
- Cluster management and scaling

### Non-Functional Requirements
- Sub-millisecond latency
- High availability (99.99%)
- Scalable to 100M+ keys
- Handle 1M+ operations per second
- Automatic failover (< 1 second)
- Memory efficiency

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
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Cache       │  │  Cache       │  │  Cache       │
│  Node 1      │  │  Node 2      │  │  Node N      │
│  (Master)    │  │  (Master)    │  │  (Master)    │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Replica 1   │  │  Replica 2   │  │  Replica N   │
│  (Slave)     │  │  (Slave)     │  │  (Slave)     │
└──────────────┘  └──────────────┘  └──────────────┘
                           │
                    ┌───────▼──────┐
                    │  Cluster      │
                    │  Manager      │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Persistent  │  │  Monitoring     │  │  Configuration│
│  Storage     │  │  Service       │  │  Service      │
│  (Disk)      │  │  (Metrics)     │  │  (Consul)    │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **Cache Node**: Individual cache instance with memory storage
2. **Cluster Manager**: Manages cluster topology and failover
3. **Consistent Hashing**: Distributes keys across nodes
4. **Replication Manager**: Handles data replication
5. **Persistence Engine**: Manages data persistence
6. **Monitoring Service**: Tracks cluster health and metrics

### Data Structures

```java
// Cache entry with metadata
public class CacheEntry {
    private String key;
    private Object value;
    private long timestamp;
    private long ttl; // Time to live in milliseconds
    private int accessCount;
    private long lastAccessed;
    private byte[] serializedValue;
    
    // Constructors, getters, setters
    public CacheEntry(String key, Object value, long ttl) {
        this.key = key;
        this.value = value;
        this.timestamp = System.currentTimeMillis();
        this.ttl = ttl;
        this.accessCount = 0;
        this.lastAccessed = this.timestamp;
        this.serializedValue = serialize(value);
    }
    
    public boolean isExpired() {
        return ttl > 0 && (System.currentTimeMillis() - timestamp) > ttl;
    }
    
    public void updateAccess() {
        this.accessCount++;
        this.lastAccessed = System.currentTimeMillis();
    }
    
    private byte[] serialize(Object value) {
        // Implementation for object serialization
        return new byte[0]; // Simplified
    }
}

// Cluster node information
public class ClusterNode {
    private String nodeId;
    private String host;
    private int port;
    private NodeRole role; // MASTER, SLAVE
    private NodeStatus status; // ACTIVE, FAILED, MAINTENANCE
    private long lastHeartbeat;
    private Set<String> slots; // Hash slots assigned to this node
    
    // Constructors, getters, setters
    public ClusterNode(String nodeId, String host, int port) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.role = NodeRole.MASTER;
        this.status = NodeStatus.ACTIVE;
        this.lastHeartbeat = System.currentTimeMillis();
        this.slots = new HashSet<>();
    }
}

// Cluster topology
public class ClusterTopology {
    private Map<String, ClusterNode> nodes;
    private Map<Integer, String> slotToNode; // Hash slot to node mapping
    private int totalSlots = 16384; // Redis uses 16384 slots
    private String clusterId;
    
    public ClusterTopology(String clusterId) {
        this.clusterId = clusterId;
        this.nodes = new ConcurrentHashMap<>();
        this.slotToNode = new ConcurrentHashMap<>();
    }
    
    public String getNodeForSlot(int slot) {
        return slotToNode.get(slot);
    }
    
    public void assignSlot(String nodeId, int slot) {
        slotToNode.put(slot, nodeId);
        nodes.get(nodeId).getSlots().add(String.valueOf(slot));
    }
    
    public void removeNode(String nodeId) {
        ClusterNode node = nodes.remove(nodeId);
        if (node != null) {
            for (String slot : node.getSlots()) {
                slotToNode.remove(Integer.parseInt(slot));
            }
        }
    }
}
```

### API Design

```http
# Set key-value pair
PUT /api/v1/cache/{key}
Content-Type: application/json
{
    "value": "Hello World",
    "ttl": 3600000
}

# Get value by key
GET /api/v1/cache/{key}
Response:
{
    "key": "user:123",
    "value": "John Doe",
    "ttl": 3600000,
    "timestamp": 1640995200000
}

# Delete key
DELETE /api/v1/cache/{key}

# Get multiple keys
POST /api/v1/cache/mget
{
    "keys": ["user:123", "user:456", "user:789"]
}

# Set multiple keys
POST /api/v1/cache/mset
{
    "pairs": [
        {"key": "user:123", "value": "John Doe"},
        {"key": "user:456", "value": "Jane Smith"}
    ]
}

# Cluster information
GET /api/v1/cluster/info
Response:
{
    "cluster_id": "cluster-001",
    "nodes": [
        {
            "node_id": "node-1",
            "host": "192.168.1.10",
            "port": 6379,
            "role": "MASTER",
            "status": "ACTIVE",
            "slots": ["0-5461"]
        }
    ],
    "total_slots": 16384,
    "active_nodes": 3
}
```

## Implementation

### Distributed Cache Service

```java
package com.cache.distributed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;

// Enums
enum NodeRole {
    MASTER, SLAVE
}

enum NodeStatus {
    ACTIVE, FAILED, MAINTENANCE
}

enum EvictionPolicy {
    LRU, LFU, TTL, RANDOM
}

// Cache Node Implementation
@Component
public class CacheNode {
    
    private final String nodeId;
    private final Map<String, CacheEntry> cache;
    private final ReadWriteLock lock;
    private final EvictionPolicy evictionPolicy;
    private final long maxMemory;
    private final ScheduledExecutorService scheduler;
    private volatile boolean isActive;
    
    public CacheNode(String nodeId, EvictionPolicy evictionPolicy, long maxMemory) {
        this.nodeId = nodeId;
        this.cache = new ConcurrentHashMap<>();
        this.lock = new ReentrantReadWriteLock();
        this.evictionPolicy = evictionPolicy;
        this.maxMemory = maxMemory;
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.isActive = true;
        
        // Start background tasks
        startExpirationTask();
        startEvictionTask();
    }
    
    public CacheEntry get(String key) {
        lock.readLock().lock();
        try {
            CacheEntry entry = cache.get(key);
            if (entry != null) {
                if (entry.isExpired()) {
                    cache.remove(key);
                    return null;
                }
                entry.updateAccess();
                return entry;
            }
            return null;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public void set(String key, Object value, long ttl) {
        lock.writeLock().lock();
        try {
            CacheEntry entry = new CacheEntry(key, value, ttl);
            cache.put(key, entry);
            
            // Check memory usage and evict if necessary
            if (getMemoryUsage() > maxMemory) {
                evictEntries();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public boolean delete(String key) {
        lock.writeLock().lock();
        try {
            return cache.remove(key) != null;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public Map<String, CacheEntry> mget(List<String> keys) {
        lock.readLock().lock();
        try {
            Map<String, CacheEntry> result = new HashMap<>();
            for (String key : keys) {
                CacheEntry entry = cache.get(key);
                if (entry != null && !entry.isExpired()) {
                    entry.updateAccess();
                    result.put(key, entry);
                }
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public void mset(Map<String, Object> keyValuePairs, long ttl) {
        lock.writeLock().lock();
        try {
            for (Map.Entry<String, Object> entry : keyValuePairs.entrySet()) {
                CacheEntry cacheEntry = new CacheEntry(entry.getKey(), entry.getValue(), ttl);
                cache.put(entry.getKey(), cacheEntry);
            }
            
            // Check memory usage and evict if necessary
            if (getMemoryUsage() > maxMemory) {
                evictEntries();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public long getMemoryUsage() {
        // Simplified memory usage calculation
        return cache.size() * 1000L; // Assume 1KB per entry
    }
    
    public int getKeyCount() {
        return cache.size();
    }
    
    public Set<String> getKeys() {
        lock.readLock().lock();
        try {
            return new HashSet<>(cache.keySet());
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private void startExpirationTask() {
        scheduler.scheduleAtFixedRate(() -> {
            lock.writeLock().lock();
            try {
                Iterator<Map.Entry<String, CacheEntry>> iterator = cache.entrySet().iterator();
                while (iterator.hasNext()) {
                    Map.Entry<String, CacheEntry> entry = iterator.next();
                    if (entry.getValue().isExpired()) {
                        iterator.remove();
                    }
                }
            } finally {
                lock.writeLock().unlock();
            }
        }, 1, 1, TimeUnit.SECONDS);
    }
    
    private void startEvictionTask() {
        scheduler.scheduleAtFixedRate(() -> {
            if (getMemoryUsage() > maxMemory * 0.9) { // Evict when 90% full
                evictEntries();
            }
        }, 5, 5, TimeUnit.SECONDS);
    }
    
    private void evictEntries() {
        lock.writeLock().lock();
        try {
            List<Map.Entry<String, CacheEntry>> entries = new ArrayList<>(cache.entrySet());
            
            switch (evictionPolicy) {
                case LRU:
                    entries.sort((e1, e2) -> Long.compare(e1.getValue().getLastAccessed(), e2.getValue().getLastAccessed()));
                    break;
                case LFU:
                    entries.sort((e1, e2) -> Integer.compare(e1.getValue().getAccessCount(), e2.getValue().getAccessCount()));
                    break;
                case TTL:
                    entries.sort((e1, e2) -> Long.compare(e1.getValue().getTimestamp(), e2.getValue().getTimestamp()));
                    break;
                case RANDOM:
                    Collections.shuffle(entries);
                    break;
            }
            
            // Remove 10% of entries
            int toRemove = Math.max(1, entries.size() / 10);
            for (int i = 0; i < toRemove; i++) {
                cache.remove(entries.get(i).getKey());
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public void shutdown() {
        isActive = false;
        scheduler.shutdown();
    }
    
    public boolean isActive() {
        return isActive;
    }
    
    public String getNodeId() {
        return nodeId;
    }
}

// Consistent Hashing Implementation
@Component
public class ConsistentHash {
    
    private final TreeMap<Long, String> ring;
    private final int virtualNodes;
    
    public ConsistentHash(int virtualNodes) {
        this.ring = new TreeMap<>();
        this.virtualNodes = virtualNodes;
    }
    
    public void addNode(String nodeId) {
        for (int i = 0; i < virtualNodes; i++) {
            String virtualNodeId = nodeId + ":" + i;
            long hash = hash(virtualNodeId);
            ring.put(hash, nodeId);
        }
    }
    
    public void removeNode(String nodeId) {
        Iterator<Map.Entry<Long, String>> iterator = ring.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, String> entry = iterator.next();
            if (entry.getValue().equals(nodeId)) {
                iterator.remove();
            }
        }
    }
    
    public String getNode(String key) {
        if (ring.isEmpty()) {
            return null;
        }
        
        long hash = hash(key);
        Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
        
        if (entry == null) {
            // Wrap around to the first node
            entry = ring.firstEntry();
        }
        
        return entry.getValue();
    }
    
    private long hash(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] hashBytes = md.digest(input.getBytes(StandardCharsets.UTF_8));
            
            // Convert to long
            long hash = 0;
            for (int i = 0; i < 8; i++) {
                hash = (hash << 8) + (hashBytes[i] & 0xff);
            }
            return hash;
        } catch (Exception e) {
            return input.hashCode();
        }
    }
    
    public Set<String> getAllNodes() {
        return new HashSet<>(ring.values());
    }
}

// Cluster Manager
@Service
public class ClusterManager {
    
    private final Map<String, CacheNode> nodes;
    private final ConsistentHash consistentHash;
    private final ClusterTopology topology;
    private final ScheduledExecutorService scheduler;
    private volatile boolean isActive;
    
    public ClusterManager() {
        this.nodes = new ConcurrentHashMap<>();
        this.consistentHash = new ConsistentHash(100); // 100 virtual nodes per physical node
        this.topology = new ClusterTopology(UUID.randomUUID().toString());
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.isActive = true;
        
        startHeartbeatTask();
        startTopologySyncTask();
    }
    
    public void addNode(String nodeId, String host, int port) {
        CacheNode node = new CacheNode(nodeId, EvictionPolicy.LRU, 1024 * 1024 * 1024); // 1GB
        nodes.put(nodeId, node);
        consistentHash.addNode(nodeId);
        
        ClusterNode clusterNode = new ClusterNode(nodeId, host, port);
        topology.getNodes().put(nodeId, clusterNode);
        
        // Assign hash slots to the new node
        assignSlotsToNode(nodeId);
    }
    
    public void removeNode(String nodeId) {
        CacheNode node = nodes.remove(nodeId);
        if (node != null) {
            node.shutdown();
            consistentHash.removeNode(nodeId);
            topology.removeNode(nodeId);
            
            // Redistribute slots to remaining nodes
            redistributeSlots(nodeId);
        }
    }
    
    public CacheNode getNodeForKey(String key) {
        String nodeId = consistentHash.getNode(key);
        return nodes.get(nodeId);
    }
    
    public CacheEntry get(String key) {
        CacheNode node = getNodeForKey(key);
        if (node != null && node.isActive()) {
            return node.get(key);
        }
        return null;
    }
    
    public void set(String key, Object value, long ttl) {
        CacheNode node = getNodeForKey(key);
        if (node != null && node.isActive()) {
            node.set(key, value, ttl);
        }
    }
    
    public boolean delete(String key) {
        CacheNode node = getNodeForKey(key);
        if (node != null && node.isActive()) {
            return node.delete(key);
        }
        return false;
    }
    
    public Map<String, CacheEntry> mget(List<String> keys) {
        Map<String, CacheEntry> result = new HashMap<>();
        
        // Group keys by node
        Map<String, List<String>> keysByNode = new HashMap<>();
        for (String key : keys) {
            String nodeId = consistentHash.getNode(key);
            keysByNode.computeIfAbsent(nodeId, k -> new ArrayList<>()).add(key);
        }
        
        // Get values from each node
        for (Map.Entry<String, List<String>> entry : keysByNode.entrySet()) {
            CacheNode node = nodes.get(entry.getKey());
            if (node != null && node.isActive()) {
                Map<String, CacheEntry> nodeResult = node.mget(entry.getValue());
                result.putAll(nodeResult);
            }
        }
        
        return result;
    }
    
    public void mset(Map<String, Object> keyValuePairs, long ttl) {
        // Group key-value pairs by node
        Map<String, Map<String, Object>> pairsByNode = new HashMap<>();
        for (Map.Entry<String, Object> entry : keyValuePairs.entrySet()) {
            String nodeId = consistentHash.getNode(entry.getKey());
            pairsByNode.computeIfAbsent(nodeId, k -> new HashMap<>()).put(entry.getKey(), entry.getValue());
        }
        
        // Set values on each node
        for (Map.Entry<String, Map<String, Object>> entry : pairsByNode.entrySet()) {
            CacheNode node = nodes.get(entry.getKey());
            if (node != null && node.isActive()) {
                node.mset(entry.getValue(), ttl);
            }
        }
    }
    
    public ClusterTopology getTopology() {
        return topology;
    }
    
    public Map<String, Object> getClusterInfo() {
        Map<String, Object> info = new HashMap<>();
        info.put("cluster_id", topology.getClusterId());
        info.put("total_nodes", nodes.size());
        info.put("active_nodes", nodes.values().stream().mapToInt(n -> n.isActive() ? 1 : 0).sum());
        info.put("total_keys", nodes.values().stream().mapToInt(CacheNode::getKeyCount).sum());
        
        List<Map<String, Object>> nodeInfo = new ArrayList<>();
        for (CacheNode node : nodes.values()) {
            Map<String, Object> nodeData = new HashMap<>();
            nodeData.put("node_id", node.getNodeId());
            nodeData.put("key_count", node.getKeyCount());
            nodeData.put("memory_usage", node.getMemoryUsage());
            nodeData.put("is_active", node.isActive());
            nodeInfo.add(nodeData);
        }
        info.put("nodes", nodeInfo);
        
        return info;
    }
    
    private void assignSlotsToNode(String nodeId) {
        int totalSlots = topology.getTotalSlots();
        int nodeCount = topology.getNodes().size();
        int slotsPerNode = totalSlots / nodeCount;
        
        int startSlot = 0;
        for (String existingNodeId : topology.getNodes().keySet()) {
            if (!existingNodeId.equals(nodeId)) {
                startSlot += slotsPerNode;
            }
        }
        
        for (int i = 0; i < slotsPerNode; i++) {
            topology.assignSlot(nodeId, startSlot + i);
        }
    }
    
    private void redistributeSlots(String removedNodeId) {
        // Get slots that were assigned to the removed node
        Set<Integer> slotsToRedistribute = new HashSet<>();
        for (Map.Entry<Integer, String> entry : topology.getSlotToNode().entrySet()) {
            if (entry.getValue().equals(removedNodeId)) {
                slotsToRedistribute.add(entry.getKey());
            }
        }
        
        // Redistribute slots to remaining nodes
        List<String> remainingNodes = new ArrayList<>(topology.getNodes().keySet());
        remainingNodes.remove(removedNodeId);
        
        int nodeIndex = 0;
        for (Integer slot : slotsToRedistribute) {
            String targetNode = remainingNodes.get(nodeIndex % remainingNodes.size());
            topology.assignSlot(targetNode, slot);
            nodeIndex++;
        }
    }
    
    private void startHeartbeatTask() {
        scheduler.scheduleAtFixedRate(() -> {
            for (CacheNode node : nodes.values()) {
                if (!node.isActive()) {
                    // Handle node failure
                    handleNodeFailure(node.getNodeId());
                }
            }
        }, 5, 5, TimeUnit.SECONDS);
    }
    
    private void startTopologySyncTask() {
        scheduler.scheduleAtFixedRate(() -> {
            // Sync topology with other cluster managers
            // This would typically involve communication with other cluster instances
        }, 10, 10, TimeUnit.SECONDS);
    }
    
    private void handleNodeFailure(String nodeId) {
        // Remove failed node and redistribute its data
        removeNode(nodeId);
        
        // Notify other nodes about the failure
        // In a real implementation, this would trigger failover procedures
    }
    
    public void shutdown() {
        isActive = false;
        scheduler.shutdown();
        for (CacheNode node : nodes.values()) {
            node.shutdown();
        }
    }
}

// Replication Manager
@Service
public class ReplicationManager {
    
    private final Map<String, List<String>> replicationMap; // master -> slaves
    private final Map<String, String> masterMap; // slave -> master
    private final ClusterManager clusterManager;
    
    public ReplicationManager(ClusterManager clusterManager) {
        this.replicationMap = new ConcurrentHashMap<>();
        this.masterMap = new ConcurrentHashMap<>();
        this.clusterManager = clusterManager;
    }
    
    public void setupReplication(String masterNodeId, List<String> slaveNodeIds) {
        replicationMap.put(masterNodeId, new ArrayList<>(slaveNodeIds));
        for (String slaveId : slaveNodeIds) {
            masterMap.put(slaveId, masterNodeId);
        }
    }
    
    public void replicateToSlaves(String masterNodeId, String key, Object value, long ttl) {
        List<String> slaves = replicationMap.get(masterNodeId);
        if (slaves != null) {
            for (String slaveId : slaves) {
                // Asynchronously replicate to slave
                replicateToSlave(slaveId, key, value, ttl);
            }
        }
    }
    
    @Async
    private void replicateToSlave(String slaveId, String key, Object value, long ttl) {
        // In a real implementation, this would send replication commands
        // to the slave nodes over the network
    }
    
    public String getMasterForSlave(String slaveId) {
        return masterMap.get(slaveId);
    }
    
    public List<String> getSlavesForMaster(String masterId) {
        return replicationMap.getOrDefault(masterId, new ArrayList<>());
    }
}

// Persistence Manager
@Service
public class PersistenceManager {
    
    private final Map<String, CacheNode> nodes;
    private final ScheduledExecutorService scheduler;
    
    public PersistenceManager(Map<String, CacheNode> nodes) {
        this.nodes = nodes;
        this.scheduler = Executors.newScheduledThreadPool(1);
        
        startPersistenceTask();
    }
    
    private void startPersistenceTask() {
        // Save to disk every 5 minutes
        scheduler.scheduleAtFixedRate(() -> {
            for (CacheNode node : nodes.values()) {
                if (node.isActive()) {
                    saveNodeToDisk(node);
                }
            }
        }, 5, 5, TimeUnit.MINUTES);
    }
    
    private void saveNodeToDisk(CacheNode node) {
        // In a real implementation, this would serialize the cache data
        // and save it to disk (RDB or AOF format)
    }
    
    public void loadFromDisk(String nodeId) {
        // In a real implementation, this would load data from disk
        // and restore it to the cache node
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class CacheController {
    
    @Autowired
    private ClusterManager clusterManager;
    
    @GetMapping("/cache/{key}")
    public Map<String, Object> get(@PathVariable String key) {
        CacheEntry entry = clusterManager.get(key);
        
        Map<String, Object> response = new HashMap<>();
        if (entry != null) {
            response.put("key", key);
            response.put("value", entry.getValue());
            response.put("ttl", entry.getTtl());
            response.put("timestamp", entry.getTimestamp());
        } else {
            response.put("error", "Key not found");
        }
        
        return response;
    }
    
    @PutMapping("/cache/{key}")
    public Map<String, String> set(@PathVariable String key, @RequestBody Map<String, Object> request) {
        Object value = request.get("value");
        long ttl = request.containsKey("ttl") ? ((Number) request.get("ttl")).longValue() : 0;
        
        clusterManager.set(key, value, ttl);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "OK");
        return response;
    }
    
    @DeleteMapping("/cache/{key}")
    public Map<String, String> delete(@PathVariable String key) {
        boolean deleted = clusterManager.delete(key);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", deleted ? "OK" : "NOT_FOUND");
        return response;
    }
    
    @PostMapping("/cache/mget")
    public Map<String, Object> mget(@RequestBody Map<String, List<String>> request) {
        List<String> keys = request.get("keys");
        Map<String, CacheEntry> entries = clusterManager.mget(keys);
        
        Map<String, Object> response = new HashMap<>();
        response.put("entries", entries);
        return response;
    }
    
    @PostMapping("/cache/mset")
    public Map<String, String> mset(@RequestBody Map<String, Object> request) {
        @SuppressWarnings("unchecked")
        Map<String, Object> pairs = (Map<String, Object>) request.get("pairs");
        long ttl = request.containsKey("ttl") ? ((Number) request.get("ttl")).longValue() : 0;
        
        clusterManager.mset(pairs, ttl);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "OK");
        return response;
    }
    
    @GetMapping("/cluster/info")
    public Map<String, Object> getClusterInfo() {
        return clusterManager.getClusterInfo();
    }
    
    @PostMapping("/cluster/nodes")
    public Map<String, String> addNode(@RequestBody Map<String, Object> request) {
        String nodeId = (String) request.get("node_id");
        String host = (String) request.get("host");
        int port = ((Number) request.get("port")).intValue();
        
        clusterManager.addNode(nodeId, host, port);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "OK");
        response.put("message", "Node added successfully");
        return response;
    }
    
    @DeleteMapping("/cluster/nodes/{nodeId}")
    public Map<String, String> removeNode(@PathVariable String nodeId) {
        clusterManager.removeNode(nodeId);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "OK");
        response.put("message", "Node removed successfully");
        return response;
    }
}

// Main Application
@SpringBootApplication
@EnableScheduling
public class DistributedCacheApplication {
    public static void main(String[] args) {
        SpringApplication.run(DistributedCacheApplication.class, args);
    }
}
```

## Scalability Considerations

### Horizontal Scaling
- **Consistent Hashing**: Distribute keys evenly across nodes
- **Virtual Nodes**: Improve load distribution
- **Dynamic Scaling**: Add/remove nodes without downtime

### High Availability
- **Replication**: Master-slave replication for data redundancy
- **Automatic Failover**: Detect failures and promote slaves
- **Health Monitoring**: Continuous health checks

### Performance Optimization
- **Memory Management**: Efficient memory usage with eviction policies
- **Connection Pooling**: Reuse connections to reduce overhead
- **Batch Operations**: Support for multi-key operations

## Capacity Planning

### Assumptions
- 100M keys
- 1M operations per second
- Average key size: 1KB
- Average value size: 10KB
- 99.99% availability

### Memory
- Keys: 100M * 1KB = 100GB
- Values: 100M * 10KB = 1TB
- Metadata: 100M * 0.1KB = 10GB
- Total: ~1.1TB

### Network
- Operations: 1M * 11KB = 11GB/s
- Replication: 1M * 11KB * 0.1 = 1.1GB/s
- Total: ~12GB/s

### Servers
- Cache nodes: 10-20 instances
- Replica nodes: 10-20 instances
- Cluster managers: 3-5 instances
- Monitoring: 2-3 instances
