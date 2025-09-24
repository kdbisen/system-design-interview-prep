# 13. API Gateway System (Bonus)

## Problem Statement

Design an API Gateway system that can:
- Route requests to appropriate microservices
- Handle authentication and authorization
- Implement rate limiting and throttling
- Provide request/response transformation
- Support service discovery and load balancing
- Monitor and log API usage

## Requirements

### Functional Requirements
- Request routing to microservices
- Authentication and authorization
- Rate limiting and throttling
- Request/response transformation
- Service discovery and health checks
- API versioning and documentation
- Request/response logging and monitoring

### Non-Functional Requirements
- Low latency (< 10ms overhead)
- High availability (99.99%)
- Handle 100K+ requests per second
- Support 1000+ microservices
- Horizontal scaling capability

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
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Auth        │  │  Rate        │  │  Transform   │
│  Service     │  │  Limiter     │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Service     │
                    │  Discovery  │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Microservice│  │  Microservice   │  │  Microservice│
│  A           │  │  B              │  │  C           │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Implementation

### API Gateway Service

```java
package com.gateway.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

// Entity Classes
@Entity
@Table(name = "api_routes")
@EntityListeners(AuditingEntityListener.class)
public class ApiRoute {
    @Id
    private String id;
    
    private String path;
    private String method;
    private String targetService;
    private String targetUrl;
    private boolean isActive = true;
    private int priority = 0;
    private String authRequired = "none"; // 'none', 'jwt', 'api_key', 'oauth'
    private String rateLimitKey; // 'user', 'ip', 'global'
    private int rateLimitValue = 1000;
    private int rateLimitWindow = 3600; // seconds
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public ApiRoute() {}
    
    public ApiRoute(String id, String path, String method, String targetService, String targetUrl) {
        this.id = id;
        this.path = path;
        this.method = method;
        this.targetService = targetService;
        this.targetUrl = targetUrl;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getPath() { return path; }
    public void setPath(String path) { this.path = path; }
    
    public String getMethod() { return method; }
    public void setMethod(String method) { this.method = method; }
    
    public String getTargetService() { return targetService; }
    public void setTargetService(String targetService) { this.targetService = targetService; }
    
    public String getTargetUrl() { return targetUrl; }
    public void setTargetUrl(String targetUrl) { this.targetUrl = targetUrl; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public int getPriority() { return priority; }
    public void setPriority(int priority) { this.priority = priority; }
    
    public String getAuthRequired() { return authRequired; }
    public void setAuthRequired(String authRequired) { this.authRequired = authRequired; }
    
    public String getRateLimitKey() { return rateLimitKey; }
    public void setRateLimitKey(String rateLimitKey) { this.rateLimitKey = rateLimitKey; }
    
    public int getRateLimitValue() { return rateLimitValue; }
    public void setRateLimitValue(int rateLimitValue) { this.rateLimitValue = rateLimitValue; }
    
    public int getRateLimitWindow() { return rateLimitWindow; }
    public void setRateLimitWindow(int rateLimitWindow) { this.rateLimitWindow = rateLimitWindow; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "service_instances")
@EntityListeners(AuditingEntityListener.class)
public class ServiceInstance {
    @Id
    private String id;
    
    private String serviceName;
    private String host;
    private int port;
    private String healthCheckUrl;
    private boolean isHealthy = true;
    private int weight = 1;
    private String metadata; // JSON string
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public ServiceInstance() {}
    
    public ServiceInstance(String id, String serviceName, String host, int port) {
        this.id = id;
        this.serviceName = serviceName;
        this.host = host;
        this.port = port;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getServiceName() { return serviceName; }
    public void setServiceName(String serviceName) { this.serviceName = serviceName; }
    
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    
    public String getHealthCheckUrl() { return healthCheckUrl; }
    public void setHealthCheckUrl(String healthCheckUrl) { this.healthCheckUrl = healthCheckUrl; }
    
    public boolean isHealthy() { return isHealthy; }
    public void setHealthy(boolean healthy) { isHealthy = healthy; }
    
    public int getWeight() { return weight; }
    public void setWeight(int weight) { this.weight = weight; }
    
    public String getMetadata() { return metadata; }
    public void setMetadata(String metadata) { this.metadata = metadata; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
    
    public String getUrl() {
        return "http://" + host + ":" + port;
    }
}

@Entity
@Table(name = "api_logs")
@EntityListeners(AuditingEntityListener.class)
public class ApiLog {
    @Id
    private String id;
    
    private String requestId;
    private String method;
    private String path;
    private String clientIp;
    private String userAgent;
    private String userId;
    private int responseStatus;
    private long responseTime; // milliseconds
    private long requestSize;
    private long responseSize;
    private String errorMessage;
    
    @CreatedDate
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public ApiLog() {}
    
    public ApiLog(String id, String requestId, String method, String path) {
        this.id = id;
        this.requestId = requestId;
        this.method = method;
        this.path = path;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }
    
    public String getMethod() { return method; }
    public void setMethod(String method) { this.method = method; }
    
    public String getPath() { return path; }
    public void setPath(String path) { this.path = path; }
    
    public String getClientIp() { return clientIp; }
    public void setClientIp(String clientIp) { this.clientIp = clientIp; }
    
    public String getUserAgent() { return userAgent; }
    public void setUserAgent(String userAgent) { this.userAgent = userAgent; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public int getResponseStatus() { return responseStatus; }
    public void setResponseStatus(int responseStatus) { this.responseStatus = responseStatus; }
    
    public long getResponseTime() { return responseTime; }
    public void setResponseTime(long responseTime) { this.responseTime = responseTime; }
    
    public long getRequestSize() { return requestSize; }
    public void setRequestSize(long requestSize) { this.requestSize = requestSize; }
    
    public long getResponseSize() { return responseSize; }
    public void setResponseSize(long responseSize) { this.responseSize = responseSize; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

// Service Classes
@Service
public class RouteService {
    
    @Autowired
    private ApiRouteRepository routeRepository;
    
    private final Map<String, ApiRoute> routeCache = new ConcurrentHashMap<>();
    
    public ApiRoute findRoute(String path, String method) {
        String cacheKey = method + ":" + path;
        ApiRoute cachedRoute = routeCache.get(cacheKey);
        
        if (cachedRoute != null) {
            return cachedRoute;
        }
        
        List<ApiRoute> routes = routeRepository.findByPathAndMethodAndIsActiveTrue(path, method);
        
        if (routes.isEmpty()) {
            // Try pattern matching
            routes = routeRepository.findByIsActiveTrue();
            for (ApiRoute route : routes) {
                if (pathMatches(path, route.getPath())) {
                    routeCache.put(cacheKey, route);
                    return route;
                }
            }
        } else {
            ApiRoute route = routes.get(0);
            routeCache.put(cacheKey, route);
            return route;
        }
        
        return null;
    }
    
    public ApiRoute createRoute(String path, String method, String targetService, String targetUrl) {
        ApiRoute route = new ApiRoute();
        route.setId(UUID.randomUUID().toString());
        route.setPath(path);
        route.setMethod(method);
        route.setTargetService(targetService);
        route.setTargetUrl(targetUrl);
        
        ApiRoute savedRoute = routeRepository.save(route);
        refreshCache();
        
        return savedRoute;
    }
    
    public List<ApiRoute> getAllRoutes() {
        return routeRepository.findByIsActiveTrueOrderByPriorityDesc();
    }
    
    public void updateRoute(String routeId, String path, String method, String targetUrl) {
        ApiRoute route = routeRepository.findById(routeId)
            .orElseThrow(() -> new RuntimeException("Route not found"));
        
        route.setPath(path);
        route.setMethod(method);
        route.setTargetUrl(targetUrl);
        
        routeRepository.save(route);
        refreshCache();
    }
    
    public void deleteRoute(String routeId) {
        ApiRoute route = routeRepository.findById(routeId)
            .orElseThrow(() -> new RuntimeException("Route not found"));
        
        route.setActive(false);
        routeRepository.save(route);
        refreshCache();
    }
    
    private boolean pathMatches(String requestPath, String routePath) {
        if (routePath.contains("*")) {
            String pattern = routePath.replace("*", ".*");
            return requestPath.matches(pattern);
        }
        return requestPath.equals(routePath);
    }
    
    private void refreshCache() {
        routeCache.clear();
    }
}

@Service
public class ServiceDiscoveryService {
    
    @Autowired
    private ServiceInstanceRepository instanceRepository;
    
    private final Map<String, List<ServiceInstance>> serviceCache = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> roundRobinCounters = new ConcurrentHashMap<>();
    
    public ServiceInstance getHealthyInstance(String serviceName) {
        List<ServiceInstance> instances = getServiceInstances(serviceName);
        
        if (instances.isEmpty()) {
            return null;
        }
        
        // Use round-robin with weights
        return selectInstance(instances, serviceName);
    }
    
    public List<ServiceInstance> getServiceInstances(String serviceName) {
        List<ServiceInstance> cached = serviceCache.get(serviceName);
        
        if (cached != null) {
            return cached.stream()
                .filter(ServiceInstance::isHealthy)
                .collect(Collectors.toList());
        }
        
        List<ServiceInstance> instances = instanceRepository.findByServiceNameAndIsHealthyTrue(serviceName);
        serviceCache.put(serviceName, instances);
        
        return instances;
    }
    
    public ServiceInstance registerInstance(String serviceName, String host, int port, String healthCheckUrl) {
        ServiceInstance instance = new ServiceInstance();
        instance.setId(UUID.randomUUID().toString());
        instance.setServiceName(serviceName);
        instance.setHost(host);
        instance.setPort(port);
        instance.setHealthCheckUrl(healthCheckUrl);
        
        ServiceInstance savedInstance = instanceRepository.save(instance);
        refreshServiceCache(serviceName);
        
        return savedInstance;
    }
    
    public void deregisterInstance(String instanceId) {
        ServiceInstance instance = instanceRepository.findById(instanceId)
            .orElseThrow(() -> new RuntimeException("Instance not found"));
        
        instance.setHealthy(false);
        instanceRepository.save(instance);
        refreshServiceCache(instance.getServiceName());
    }
    
    public void updateInstanceHealth(String instanceId, boolean isHealthy) {
        ServiceInstance instance = instanceRepository.findById(instanceId)
            .orElseThrow(() -> new RuntimeException("Instance not found"));
        
        instance.setHealthy(isHealthy);
        instanceRepository.save(instance);
        refreshServiceCache(instance.getServiceName());
    }
    
    private ServiceInstance selectInstance(List<ServiceInstance> instances, String serviceName) {
        if (instances.size() == 1) {
            return instances.get(0);
        }
        
        // Weighted round-robin
        int totalWeight = instances.stream().mapToInt(ServiceInstance::getWeight).sum();
        AtomicLong counter = roundRobinCounters.computeIfAbsent(serviceName, k -> new AtomicLong(0));
        
        long current = counter.getAndIncrement() % totalWeight;
        int weightSum = 0;
        
        for (ServiceInstance instance : instances) {
            weightSum += instance.getWeight();
            if (current < weightSum) {
                return instance;
            }
        }
        
        return instances.get(0);
    }
    
    private void refreshServiceCache(String serviceName) {
        serviceCache.remove(serviceName);
    }
}

@Service
public class AuthenticationService {
    
    @Autowired
    private WebClient webClient;
    
    public AuthResult authenticate(String token, String authType) {
        try {
            switch (authType.toLowerCase()) {
                case "jwt":
                    return validateJwtToken(token);
                case "api_key":
                    return validateApiKey(token);
                case "oauth":
                    return validateOAuthToken(token);
                default:
                    return new AuthResult(false, null, "Unsupported auth type");
            }
        } catch (Exception e) {
            return new AuthResult(false, null, "Authentication failed: " + e.getMessage());
        }
    }
    
    private AuthResult validateJwtToken(String token) {
        // In real implementation, validate JWT token
        // For demo, assume token is valid if it's not empty
        if (token != null && !token.isEmpty()) {
            return new AuthResult(true, "user123", null);
        }
        return new AuthResult(false, null, "Invalid JWT token");
    }
    
    private AuthResult validateApiKey(String apiKey) {
        // In real implementation, validate API key against database
        if (apiKey != null && apiKey.startsWith("api_")) {
            return new AuthResult(true, "client456", null);
        }
        return new AuthResult(false, null, "Invalid API key");
    }
    
    private AuthResult validateOAuthToken(String token) {
        // In real implementation, validate OAuth token with OAuth provider
        if (token != null && token.startsWith("oauth_")) {
            return new AuthResult(true, "oauth_user789", null);
        }
        return new AuthResult(false, null, "Invalid OAuth token");
    }
}

public class AuthResult {
    private boolean authenticated;
    private String userId;
    private String errorMessage;
    
    public AuthResult(boolean authenticated, String userId, String errorMessage) {
        this.authenticated = authenticated;
        this.userId = userId;
        this.errorMessage = errorMessage;
    }
    
    // Getters and setters
    public boolean isAuthenticated() { return authenticated; }
    public void setAuthenticated(boolean authenticated) { this.authenticated = authenticated; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
}

@Service
public class RateLimitService {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    public boolean isAllowed(String key, int limit, int windowSeconds) {
        String redisKey = "rate_limit:" + key;
        long currentTime = System.currentTimeMillis() / 1000;
        long windowStart = currentTime - windowSeconds;
        
        // Use sliding window algorithm
        redisTemplate.opsForZSet().removeRangeByScore(redisKey, 0, windowStart);
        
        long currentCount = redisTemplate.opsForZSet().count(redisKey, windowStart, currentTime);
        
        if (currentCount < limit) {
            redisTemplate.opsForZSet().add(redisKey, String.valueOf(currentTime), currentTime);
            redisTemplate.expire(redisKey, Duration.ofSeconds(windowSeconds));
            return true;
        }
        
        return false;
    }
}

@Service
public class LoggingService {
    
    @Autowired
    private ApiLogRepository logRepository;
    
    public void logRequest(String requestId, String method, String path, String clientIp, 
                         String userAgent, String userId, long requestSize) {
        ApiLog log = new ApiLog();
        log.setId(UUID.randomUUID().toString());
        log.setRequestId(requestId);
        log.setMethod(method);
        log.setPath(path);
        log.setClientIp(clientIp);
        log.setUserAgent(userAgent);
        log.setUserId(userId);
        log.setRequestSize(requestSize);
        
        logRepository.save(log);
    }
    
    public void logResponse(String requestId, int responseStatus, long responseTime, 
                           long responseSize, String errorMessage) {
        Optional<ApiLog> logOpt = logRepository.findByRequestId(requestId);
        if (logOpt.isPresent()) {
            ApiLog log = logOpt.get();
            log.setResponseStatus(responseStatus);
            log.setResponseTime(responseTime);
            log.setResponseSize(responseSize);
            log.setErrorMessage(errorMessage);
            
            logRepository.save(log);
        }
    }
}

// Gateway Filters
@Component
public class AuthenticationFilter extends AbstractGatewayFilterFactory<AuthenticationFilter.Config> {
    
    @Autowired
    private AuthenticationService authService;
    
    public AuthenticationFilter() {
        super(Config.class);
    }
    
    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            ServerHttpRequest request = exchange.getRequest();
            String authHeader = request.getHeaders().getFirst("Authorization");
            
            if (authHeader == null || !authHeader.startsWith("Bearer ")) {
                ServerHttpResponse response = exchange.getResponse();
                response.setStatusCode(HttpStatus.UNAUTHORIZED);
                return response.setComplete();
            }
            
            String token = authHeader.substring(7);
            AuthResult authResult = authService.authenticate(token, "jwt");
            
            if (!authResult.isAuthenticated()) {
                ServerHttpResponse response = exchange.getResponse();
                response.setStatusCode(HttpStatus.UNAUTHORIZED);
                return response.setComplete();
            }
            
            // Add user ID to request headers
            ServerHttpRequest modifiedRequest = request.mutate()
                .header("X-User-ID", authResult.getUserId())
                .build();
            
            return chain.filter(exchange.mutate().request(modifiedRequest).build());
        };
    }
    
    public static class Config {
        // Configuration properties
    }
}

@Component
public class RateLimitFilter extends AbstractGatewayFilterFactory<RateLimitFilter.Config> {
    
    @Autowired
    private RateLimitService rateLimitService;
    
    public RateLimitFilter() {
        super(Config.class);
    }
    
    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            ServerHttpRequest request = exchange.getRequest();
            String clientIp = getClientIp(request);
            String userId = request.getHeaders().getFirst("X-User-ID");
            
            String rateLimitKey = userId != null ? "user:" + userId : "ip:" + clientIp;
            
            if (!rateLimitService.isAllowed(rateLimitKey, config.getLimit(), config.getWindow())) {
                ServerHttpResponse response = exchange.getResponse();
                response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                response.getHeaders().add("Retry-After", String.valueOf(config.getWindow()));
                return response.setComplete();
            }
            
            return chain.filter(exchange);
        };
    }
    
    private String getClientIp(ServerHttpRequest request) {
        String xForwardedFor = request.getHeaders().getFirst("X-Forwarded-For");
        if (xForwardedFor != null && !xForwardedFor.isEmpty()) {
            return xForwardedFor.split(",")[0].trim();
        }
        return request.getRemoteAddress().getAddress().getHostAddress();
    }
    
    public static class Config {
        private int limit = 1000;
        private int window = 3600;
        
        // Getters and setters
        public int getLimit() { return limit; }
        public void setLimit(int limit) { this.limit = limit; }
        
        public int getWindow() { return window; }
        public void setWindow(int window) { this.window = window; }
    }
}

@Component
public class LoggingFilter extends AbstractGatewayFilterFactory<LoggingFilter.Config> {
    
    @Autowired
    private LoggingService loggingService;
    
    public LoggingFilter() {
        super(Config.class);
    }
    
    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            ServerHttpRequest request = exchange.getRequest();
            String requestId = UUID.randomUUID().toString();
            long startTime = System.currentTimeMillis();
            
            // Log request
            String clientIp = getClientIp(request);
            String userAgent = request.getHeaders().getFirst("User-Agent");
            String userId = request.getHeaders().getFirst("X-User-ID");
            
            loggingService.logRequest(requestId, request.getMethod().name(), 
                request.getPath().value(), clientIp, userAgent, userId, 
                request.getHeaders().getContentLength());
            
            return chain.filter(exchange).then(Mono.fromRunnable(() -> {
                ServerHttpResponse response = exchange.getResponse();
                long responseTime = System.currentTimeMillis() - startTime;
                
                // Log response
                loggingService.logResponse(requestId, response.getStatusCode().value(), 
                    responseTime, response.getHeaders().getContentLength(), null);
            }));
        };
    }
    
    private String getClientIp(ServerHttpRequest request) {
        String xForwardedFor = request.getHeaders().getFirst("X-Forwarded-For");
        if (xForwardedFor != null && !xForwardedFor.isEmpty()) {
            return xForwardedFor.split(",")[0].trim();
        }
        return request.getRemoteAddress().getAddress().getHostAddress();
    }
    
    public static class Config {
        // Configuration properties
    }
}

// Repository Interfaces
@Repository
public interface ApiRouteRepository extends JpaRepository<ApiRoute, String> {
    List<ApiRoute> findByPathAndMethodAndIsActiveTrue(String path, String method);
    List<ApiRoute> findByIsActiveTrueOrderByPriorityDesc();
}

@Repository
public interface ServiceInstanceRepository extends JpaRepository<ServiceInstance, String> {
    List<ServiceInstance> findByServiceNameAndIsHealthyTrue(String serviceName);
    List<ServiceInstance> findByServiceName(String serviceName);
}

@Repository
public interface ApiLogRepository extends JpaRepository<ApiLog, String> {
    Optional<ApiLog> findByRequestId(String requestId);
    List<ApiLog> findByTimestampBetween(LocalDateTime startTime, LocalDateTime endTime);
}

// Configuration
@Configuration
public class GatewayConfig {
    
    @Bean
    public RouteLocator customRouteLocator(RouteLocatorBuilder builder, 
                                         AuthenticationFilter authFilter,
                                         RateLimitFilter rateLimitFilter,
                                         LoggingFilter loggingFilter) {
        return builder.routes()
            .route("user-service", r -> r.path("/api/users/**")
                .filters(f -> f.filter(authFilter.apply(new AuthenticationFilter.Config()))
                              .filter(rateLimitFilter.apply(new RateLimitFilter.Config()))
                              .filter(loggingFilter.apply(new LoggingFilter.Config())))
                .uri("http://user-service:8080"))
            .route("order-service", r -> r.path("/api/orders/**")
                .filters(f -> f.filter(authFilter.apply(new AuthenticationFilter.Config()))
                              .filter(rateLimitFilter.apply(new RateLimitFilter.Config()))
                              .filter(loggingFilter.apply(new LoggingFilter.Config())))
                .uri("http://order-service:8080"))
            .route("product-service", r -> r.path("/api/products/**")
                .filters(f -> f.filter(rateLimitFilter.apply(new RateLimitFilter.Config()))
                              .filter(loggingFilter.apply(new LoggingFilter.Config())))
                .uri("http://product-service:8080"))
            .build();
    }
    
    @Bean
    public WebClient webClient() {
        return WebClient.builder().build();
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1/gateway")
public class GatewayController {
    
    @Autowired
    private RouteService routeService;
    
    @Autowired
    private ServiceDiscoveryService serviceDiscoveryService;
    
    @PostMapping("/routes")
    public ApiRoute createRoute(@RequestBody Map<String, Object> request) {
        String path = (String) request.get("path");
        String method = (String) request.get("method");
        String targetService = (String) request.get("target_service");
        String targetUrl = (String) request.get("target_url");
        
        return routeService.createRoute(path, method, targetService, targetUrl);
    }
    
    @GetMapping("/routes")
    public List<ApiRoute> getAllRoutes() {
        return routeService.getAllRoutes();
    }
    
    @PutMapping("/routes/{routeId}")
    public void updateRoute(@PathVariable String routeId, @RequestBody Map<String, Object> request) {
        String path = (String) request.get("path");
        String method = (String) request.get("method");
        String targetUrl = (String) request.get("target_url");
        
        routeService.updateRoute(routeId, path, method, targetUrl);
    }
    
    @DeleteMapping("/routes/{routeId}")
    public void deleteRoute(@PathVariable String routeId) {
        routeService.deleteRoute(routeId);
    }
    
    @PostMapping("/services/register")
    public ServiceInstance registerService(@RequestBody Map<String, Object> request) {
        String serviceName = (String) request.get("service_name");
        String host = (String) request.get("host");
        int port = ((Number) request.get("port")).intValue();
        String healthCheckUrl = (String) request.get("health_check_url");
        
        return serviceDiscoveryService.registerInstance(serviceName, host, port, healthCheckUrl);
    }
    
    @PostMapping("/services/{instanceId}/health")
    public void updateServiceHealth(@PathVariable String instanceId, @RequestBody Map<String, Boolean> request) {
        boolean isHealthy = request.get("healthy");
        serviceDiscoveryService.updateInstanceHealth(instanceId, isHealthy);
    }
    
    @DeleteMapping("/services/{instanceId}")
    public void deregisterService(@PathVariable String instanceId) {
        serviceDiscoveryService.deregisterInstance(instanceId);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class ApiGatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(ApiGatewayApplication.class, args);
    }
}
```

## Scalability Considerations

### Load Balancing
- **Multiple Gateway Instances**: Deploy multiple gateway instances
- **Health Checks**: Monitor gateway health and remove unhealthy instances
- **Circuit Breakers**: Implement circuit breakers for downstream services

### Performance Optimization
- **Connection Pooling**: Reuse connections to downstream services
- **Caching**: Cache route configurations and service instances
- **Async Processing**: Use reactive programming for better performance

### Monitoring and Observability
- **Metrics Collection**: Collect metrics for all requests
- **Distributed Tracing**: Implement distributed tracing
- **Alerting**: Set up alerts for failures and performance issues

## Capacity Planning

### Assumptions
- 100K requests per second
- 1000 microservices
- Average response time: 100ms
- Gateway overhead: <10ms

### Servers
- Gateway instances: 20-50 instances
- Load balancers: 3-5 instances
- Redis: 3-5 instances
- Database: 1 master + 3 read replicas

### Storage
- Route configurations: 1KB per route
- Service instances: 0.5KB per instance
- API logs: 1KB per request
- Total: ~100MB + 100GB/day (logs)
