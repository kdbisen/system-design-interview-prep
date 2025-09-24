# 15. Distributed Task Scheduler (Bonus)

## Problem Statement

Design a distributed task scheduler system that can:
- Schedule and execute tasks across multiple servers
- Handle cron-like scheduling with complex expressions
- Support task dependencies and workflows
- Provide fault tolerance and task retry mechanisms
- Scale horizontally across multiple nodes
- Support different task types (HTTP, database, custom)

## Requirements

### Functional Requirements
- Schedule tasks with cron expressions
- Execute tasks on distributed workers
- Support task dependencies and workflows
- Handle task retries and error handling
- Provide task monitoring and logging
- Support different task types and payloads

### Non-Functional Requirements
- Handle 100K+ scheduled tasks
- Sub-second task scheduling accuracy
- 99.9% availability
- Horizontal scaling capability
- Fault tolerance and recovery

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client 1  │    │   Client 2  │    │   Client N │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌─────────────┐
                    │  Task       │
                    │  Scheduler  │
                    │  API        │
                    └─────────────┘
                           │
                    ┌─────────────┐
                    │  Task       │
                    │  Store      │
                    │  (Database) │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Scheduler   │  │  Scheduler   │  │  Scheduler   │
│  Node 1      │  │  Node 2      │  │  Node N      │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Message     │
                    │  Queue       │
                    │  (Kafka)     │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Worker       │  │  Worker         │  │  Worker       │
│  Node 1       │  │  Node 2         │  │  Node N       │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Implementation

### Distributed Task Scheduler Service

```java
package com.scheduler.distributed;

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
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

// Entity Classes
@Entity
@Table(name = "scheduled_tasks")
@EntityListeners(AuditingEntityListener.class)
public class ScheduledTask {
    @Id
    private String id;
    
    private String name;
    private String description;
    private String cronExpression;
    private String taskType; // 'http', 'database', 'custom'
    private String taskPayload; // JSON string
    private String status; // 'active', 'paused', 'completed', 'failed'
    private int maxRetries = 3;
    private int retryCount = 0;
    private LocalDateTime nextExecutionTime;
    private LocalDateTime lastExecutionTime;
    private String lastError;
    private String createdBy;
    private String tags; // Comma-separated tags
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public ScheduledTask() {}
    
    public ScheduledTask(String id, String name, String cronExpression, String taskType) {
        this.id = id;
        this.name = name;
        this.cronExpression = cronExpression;
        this.taskType = taskType;
        this.status = "active";
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    
    public String getCronExpression() { return cronExpression; }
    public void setCronExpression(String cronExpression) { this.cronExpression = cronExpression; }
    
    public String getTaskType() { return taskType; }
    public void setTaskType(String taskType) { this.taskType = taskType; }
    
    public String getTaskPayload() { return taskPayload; }
    public void setTaskPayload(String taskPayload) { this.taskPayload = taskPayload; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    
    public int getRetryCount() { return retryCount; }
    public void setRetryCount(int retryCount) { this.retryCount = retryCount; }
    
    public LocalDateTime getNextExecutionTime() { return nextExecutionTime; }
    public void setNextExecutionTime(LocalDateTime nextExecutionTime) { this.nextExecutionTime = nextExecutionTime; }
    
    public LocalDateTime getLastExecutionTime() { return lastExecutionTime; }
    public void setLastExecutionTime(LocalDateTime lastExecutionTime) { this.lastExecutionTime = lastExecutionTime; }
    
    public String getLastError() { return lastError; }
    public void setLastError(String lastError) { this.lastError = lastError; }
    
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }
    
    public String getTags() { return tags; }
    public void setTags(String tags) { this.tags = tags; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "task_executions")
@EntityListeners(AuditingEntityListener.class)
public class TaskExecution {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "task_id", nullable = false)
    private ScheduledTask task;
    
    private String status; // 'running', 'completed', 'failed', 'cancelled'
    private LocalDateTime startedAt;
    private LocalDateTime completedAt;
    private long duration; // milliseconds
    private String result;
    private String errorMessage;
    private String workerNode;
    private int attemptNumber;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public TaskExecution() {}
    
    public TaskExecution(String id, ScheduledTask task, String workerNode, int attemptNumber) {
        this.id = id;
        this.task = task;
        this.workerNode = workerNode;
        this.attemptNumber = attemptNumber;
        this.status = "running";
        this.startedAt = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public ScheduledTask getTask() { return task; }
    public void setTask(ScheduledTask task) { this.task = task; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public LocalDateTime getStartedAt() { return startedAt; }
    public void setStartedAt(LocalDateTime startedAt) { this.startedAt = startedAt; }
    
    public LocalDateTime getCompletedAt() { return completedAt; }
    public void setCompletedAt(LocalDateTime completedAt) { this.completedAt = completedAt; }
    
    public long getDuration() { return duration; }
    public void setDuration(long duration) { this.duration = duration; }
    
    public String getResult() { return result; }
    public void setResult(String result) { this.result = result; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    
    public String getWorkerNode() { return workerNode; }
    public void setWorkerNode(String workerNode) { this.workerNode = workerNode; }
    
    public int getAttemptNumber() { return attemptNumber; }
    public void setAttemptNumber(int attemptNumber) { this.attemptNumber = attemptNumber; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

@Entity
@Table(name = "task_dependencies")
@EntityListeners(AuditingEntityListener.class)
public class TaskDependency {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "task_id", nullable = false)
    private ScheduledTask task;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "depends_on_task_id", nullable = false)
    private ScheduledTask dependsOnTask;
    
    private String condition; // 'success', 'failure', 'completion'
    private int delaySeconds = 0;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public TaskDependency() {}
    
    public TaskDependency(String id, ScheduledTask task, ScheduledTask dependsOnTask, String condition) {
        this.id = id;
        this.task = task;
        this.dependsOnTask = dependsOnTask;
        this.condition = condition;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public ScheduledTask getTask() { return task; }
    public void setTask(ScheduledTask task) { this.task = task; }
    
    public ScheduledTask getDependsOnTask() { return dependsOnTask; }
    public void setDependsOnTask(ScheduledTask dependsOnTask) { this.dependsOnTask = dependsOnTask; }
    
    public String getCondition() { return condition; }
    public void setCondition(String condition) { this.condition = condition; }
    
    public int getDelaySeconds() { return delaySeconds; }
    public void setDelaySeconds(int delaySeconds) { this.delaySeconds = delaySeconds; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

// Service Classes
@Service
public class TaskSchedulerService {
    
    @Autowired
    private ScheduledTaskRepository taskRepository;
    
    @Autowired
    private TaskExecutionRepository executionRepository;
    
    @Autowired
    private TaskDependencyRepository dependencyRepository;
    
    @Autowired
    private CronExpressionParser cronParser;
    
    @Autowired
    private KafkaTemplate<String, TaskExecutionRequest> kafkaTemplate;
    
    public ScheduledTask createTask(String name, String cronExpression, String taskType, String taskPayload) {
        ScheduledTask task = new ScheduledTask();
        task.setId(UUID.randomUUID().toString());
        task.setName(name);
        task.setCronExpression(cronExpression);
        task.setTaskType(taskType);
        task.setTaskPayload(taskPayload);
        task.setStatus("active");
        
        // Calculate next execution time
        LocalDateTime nextExecution = cronParser.getNextExecutionTime(cronExpression);
        task.setNextExecutionTime(nextExecution);
        
        return taskRepository.save(task);
    }
    
    public ScheduledTask updateTask(String taskId, String name, String cronExpression, String taskPayload) {
        ScheduledTask task = taskRepository.findById(taskId)
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        task.setName(name);
        task.setCronExpression(cronExpression);
        task.setTaskPayload(taskPayload);
        
        // Recalculate next execution time
        LocalDateTime nextExecution = cronParser.getNextExecutionTime(cronExpression);
        task.setNextExecutionTime(nextExecution);
        
        return taskRepository.save(task);
    }
    
    public void pauseTask(String taskId) {
        ScheduledTask task = taskRepository.findById(taskId)
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        task.setStatus("paused");
        taskRepository.save(task);
    }
    
    public void resumeTask(String taskId) {
        ScheduledTask task = taskRepository.findById(taskId)
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        task.setStatus("active");
        
        // Recalculate next execution time
        LocalDateTime nextExecution = cronParser.getNextExecutionTime(task.getCronExpression());
        task.setNextExecutionTime(nextExecution);
        
        taskRepository.save(task);
    }
    
    public void deleteTask(String taskId) {
        ScheduledTask task = taskRepository.findById(taskId)
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        task.setStatus("deleted");
        taskRepository.save(task);
    }
    
    public List<ScheduledTask> getTasksByStatus(String status) {
        return taskRepository.findByStatus(status);
    }
    
    public List<ScheduledTask> getTasksDueForExecution() {
        LocalDateTime now = LocalDateTime.now();
        return taskRepository.findByStatusAndNextExecutionTimeLessThanEqual("active", now);
    }
    
    public void addTaskDependency(String taskId, String dependsOnTaskId, String condition, int delaySeconds) {
        ScheduledTask task = taskRepository.findById(taskId)
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        ScheduledTask dependsOnTask = taskRepository.findById(dependsOnTaskId)
            .orElseThrow(() -> new RuntimeException("Depends on task not found"));
        
        TaskDependency dependency = new TaskDependency();
        dependency.setId(UUID.randomUUID().toString());
        dependency.setTask(task);
        dependency.setDependsOnTask(dependsOnTask);
        dependency.setCondition(condition);
        dependency.setDelaySeconds(delaySeconds);
        
        dependencyRepository.save(dependency);
    }
    
    @Scheduled(fixedDelay = 10000) // Every 10 seconds
    public void scheduleTasks() {
        List<ScheduledTask> dueTasks = getTasksDueForExecution();
        
        for (ScheduledTask task : dueTasks) {
            try {
                // Check dependencies
                if (areDependenciesSatisfied(task)) {
                    scheduleTaskExecution(task);
                }
            } catch (Exception e) {
                System.err.println("Error scheduling task " + task.getId() + ": " + e.getMessage());
            }
        }
    }
    
    private boolean areDependenciesSatisfied(ScheduledTask task) {
        List<TaskDependency> dependencies = dependencyRepository.findByTask(task);
        
        for (TaskDependency dependency : dependencies) {
            if (!isDependencySatisfied(dependency)) {
                return false;
            }
        }
        
        return true;
    }
    
    private boolean isDependencySatisfied(TaskDependency dependency) {
        ScheduledTask dependsOnTask = dependency.getDependsOnTask();
        
        // Get the latest execution of the dependency task
        List<TaskExecution> executions = executionRepository.findByTaskOrderByStartedAtDesc(dependsOnTask);
        
        if (executions.isEmpty()) {
            return false;
        }
        
        TaskExecution latestExecution = executions.get(0);
        
        switch (dependency.getCondition().toLowerCase()) {
            case "success":
                return "completed".equals(latestExecution.getStatus());
            case "failure":
                return "failed".equals(latestExecution.getStatus());
            case "completion":
                return "completed".equals(latestExecution.getStatus()) || "failed".equals(latestExecution.getStatus());
            default:
                return false;
        }
    }
    
    private void scheduleTaskExecution(ScheduledTask task) {
        TaskExecutionRequest request = new TaskExecutionRequest();
        request.setTaskId(task.getId());
        request.setTaskType(task.getTaskType());
        request.setTaskPayload(task.getTaskPayload());
        request.setAttemptNumber(task.getRetryCount() + 1);
        
        // Send to Kafka for worker processing
        kafkaTemplate.send("task-executions", request);
        
        // Update task's next execution time
        LocalDateTime nextExecution = cronParser.getNextExecutionTime(task.getCronExpression());
        task.setNextExecutionTime(nextExecution);
        taskRepository.save(task);
    }
}

@Service
public class TaskWorkerService {
    
    @Autowired
    private TaskExecutionRepository executionRepository;
    
    @Autowired
    private ScheduledTaskRepository taskRepository;
    
    @Autowired
    private Map<String, TaskExecutor> taskExecutors;
    
    private final String workerNodeId = UUID.randomUUID().toString();
    
    @KafkaListener(topics = "task-executions", groupId = "task-workers")
    public void executeTask(TaskExecutionRequest request) {
        ScheduledTask task = taskRepository.findById(request.getTaskId())
            .orElseThrow(() -> new RuntimeException("Task not found"));
        
        TaskExecution execution = new TaskExecution();
        execution.setId(UUID.randomUUID().toString());
        execution.setTask(task);
        execution.setWorkerNode(workerNodeId);
        execution.setAttemptNumber(request.getAttemptNumber());
        execution.setStatus("running");
        execution.setStartedAt(LocalDateTime.now());
        
        executionRepository.save(execution);
        
        try {
            // Get appropriate executor
            TaskExecutor executor = taskExecutors.get(request.getTaskType());
            if (executor == null) {
                throw new RuntimeException("No executor found for task type: " + request.getTaskType());
            }
            
            // Execute task
            String result = executor.execute(request.getTaskPayload());
            
            // Mark as completed
            execution.setStatus("completed");
            execution.setCompletedAt(LocalDateTime.now());
            execution.setDuration(System.currentTimeMillis() - execution.getStartedAt().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli());
            execution.setResult(result);
            
            // Update task
            task.setLastExecutionTime(execution.getStartedAt());
            task.setRetryCount(0); // Reset retry count on success
            task.setLastError(null);
            
        } catch (Exception e) {
            // Mark as failed
            execution.setStatus("failed");
            execution.setCompletedAt(LocalDateTime.now());
            execution.setDuration(System.currentTimeMillis() - execution.getStartedAt().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli());
            execution.setErrorMessage(e.getMessage());
            
            // Update task
            task.setRetryCount(task.getRetryCount() + 1);
            task.setLastError(e.getMessage());
            
            // Schedule retry if within limits
            if (task.getRetryCount() < task.getMaxRetries()) {
                scheduleRetry(task, execution);
            } else {
                task.setStatus("failed");
            }
        }
        
        executionRepository.save(execution);
        taskRepository.save(task);
    }
    
    private void scheduleRetry(ScheduledTask task, TaskExecution execution) {
        // Schedule retry with exponential backoff
        long delayMs = Math.min(1000 * (long) Math.pow(2, task.getRetryCount()), 300000); // Max 5 minutes
        
        // In real implementation, use a delay queue or scheduler
        // For demo, we'll just update the next execution time
        LocalDateTime retryTime = LocalDateTime.now().plusSeconds(delayMs / 1000);
        task.setNextExecutionTime(retryTime);
    }
}

// Task Executors
public interface TaskExecutor {
    String execute(String payload);
}

@Component("http")
public class HttpTaskExecutor implements TaskExecutor {
    
    @Autowired
    private RestTemplate restTemplate;
    
    @Override
    public String execute(String payload) {
        try {
            // Parse HTTP task payload
            Map<String, Object> httpTask = parseJson(payload);
            
            String url = (String) httpTask.get("url");
            String method = (String) httpTask.getOrDefault("method", "GET");
            Map<String, Object> headers = (Map<String, Object>) httpTask.getOrDefault("headers", new HashMap<>());
            Object body = httpTask.get("body");
            
            // Execute HTTP request
            HttpHeaders httpHeaders = new HttpHeaders();
            headers.forEach((key, value) -> httpHeaders.add(key, value.toString()));
            
            HttpEntity<Object> entity = new HttpEntity<>(body, httpHeaders);
            
            ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.valueOf(method), entity, String.class);
            
            return "HTTP " + response.getStatusCode() + ": " + response.getBody();
            
        } catch (Exception e) {
            throw new RuntimeException("HTTP task execution failed: " + e.getMessage(), e);
        }
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
}

@Component("database")
public class DatabaseTaskExecutor implements TaskExecutor {
    
    @Autowired
    private JdbcTemplate jdbcTemplate;
    
    @Override
    public String execute(String payload) {
        try {
            // Parse database task payload
            Map<String, Object> dbTask = parseJson(payload);
            
            String sql = (String) dbTask.get("sql");
            List<Object> parameters = (List<Object>) dbTask.getOrDefault("parameters", new ArrayList<>());
            
            // Execute SQL
            int rowsAffected = jdbcTemplate.update(sql, parameters.toArray());
            
            return "Database task completed. Rows affected: " + rowsAffected;
            
        } catch (Exception e) {
            throw new RuntimeException("Database task execution failed: " + e.getMessage(), e);
        }
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
}

@Component("custom")
public class CustomTaskExecutor implements TaskExecutor {
    
    @Override
    public String execute(String payload) {
        try {
            // Parse custom task payload
            Map<String, Object> customTask = parseJson(payload);
            
            String command = (String) customTask.get("command");
            List<String> args = (List<String>) customTask.getOrDefault("args", new ArrayList<>());
            
            // Execute custom command
            ProcessBuilder processBuilder = new ProcessBuilder();
            processBuilder.command(command);
            processBuilder.command().addAll(args);
            
            Process process = processBuilder.start();
            int exitCode = process.waitFor();
            
            if (exitCode == 0) {
                return "Custom task completed successfully";
            } else {
                throw new RuntimeException("Custom task failed with exit code: " + exitCode);
            }
            
        } catch (Exception e) {
            throw new RuntimeException("Custom task execution failed: " + e.getMessage(), e);
        }
    }
    
    private Map<String, Object> parseJson(String json) {
        // Simplified JSON parsing - in real implementation use Jackson or Gson
        Map<String, Object> result = new HashMap<>();
        // This is a simplified implementation
        return result;
    }
}

// Cron Expression Parser
@Service
public class CronExpressionParser {
    
    public LocalDateTime getNextExecutionTime(String cronExpression) {
        // Simplified cron parser - in real implementation use a proper cron library
        // This is a basic implementation for demo purposes
        
        String[] parts = cronExpression.split(" ");
        if (parts.length != 5) {
            throw new IllegalArgumentException("Invalid cron expression: " + cronExpression);
        }
        
        LocalDateTime now = LocalDateTime.now();
        
        // For demo, just add 1 minute to current time
        // In real implementation, parse the cron expression properly
        return now.plusMinutes(1);
    }
    
    public boolean isValidCronExpression(String cronExpression) {
        try {
            String[] parts = cronExpression.split(" ");
            return parts.length == 5;
        } catch (Exception e) {
            return false;
        }
    }
}

// DTOs
public class TaskExecutionRequest {
    private String taskId;
    private String taskType;
    private String taskPayload;
    private int attemptNumber;
    
    // Constructors, getters, setters
    public TaskExecutionRequest() {}
    
    public TaskExecutionRequest(String taskId, String taskType, String taskPayload, int attemptNumber) {
        this.taskId = taskId;
        this.taskType = taskType;
        this.taskPayload = taskPayload;
        this.attemptNumber = attemptNumber;
    }
    
    // Getters and setters
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    
    public String getTaskType() { return taskType; }
    public void setTaskType(String taskType) { this.taskType = taskType; }
    
    public String getTaskPayload() { return taskPayload; }
    public void setTaskPayload(String taskPayload) { this.taskPayload = taskPayload; }
    
    public int getAttemptNumber() { return attemptNumber; }
    public void setAttemptNumber(int attemptNumber) { this.attemptNumber = attemptNumber; }
}

// Repository Interfaces
@Repository
public interface ScheduledTaskRepository extends JpaRepository<ScheduledTask, String> {
    List<ScheduledTask> findByStatus(String status);
    List<ScheduledTask> findByStatusAndNextExecutionTimeLessThanEqual(String status, LocalDateTime nextExecutionTime);
}

@Repository
public interface TaskExecutionRepository extends JpaRepository<TaskExecution, String> {
    List<TaskExecution> findByTaskOrderByStartedAtDesc(ScheduledTask task);
    List<TaskExecution> findByStatus(String status);
}

@Repository
public interface TaskDependencyRepository extends JpaRepository<TaskDependency, String> {
    List<TaskDependency> findByTask(ScheduledTask task);
}

// REST Controller
@RestController
@RequestMapping("/api/v1/scheduler")
public class TaskSchedulerController {
    
    @Autowired
    private TaskSchedulerService schedulerService;
    
    @PostMapping("/tasks")
    public ScheduledTask createTask(@RequestBody Map<String, Object> request) {
        String name = (String) request.get("name");
        String cronExpression = (String) request.get("cron_expression");
        String taskType = (String) request.get("task_type");
        String taskPayload = (String) request.get("task_payload");
        
        return schedulerService.createTask(name, cronExpression, taskType, taskPayload);
    }
    
    @GetMapping("/tasks")
    public List<ScheduledTask> getTasks(@RequestParam(required = false) String status) {
        if (status != null) {
            return schedulerService.getTasksByStatus(status);
        }
        return schedulerService.getTasksByStatus("active");
    }
    
    @PutMapping("/tasks/{taskId}")
    public ScheduledTask updateTask(@PathVariable String taskId, @RequestBody Map<String, Object> request) {
        String name = (String) request.get("name");
        String cronExpression = (String) request.get("cron_expression");
        String taskPayload = (String) request.get("task_payload");
        
        return schedulerService.updateTask(taskId, name, cronExpression, taskPayload);
    }
    
    @PostMapping("/tasks/{taskId}/pause")
    public void pauseTask(@PathVariable String taskId) {
        schedulerService.pauseTask(taskId);
    }
    
    @PostMapping("/tasks/{taskId}/resume")
    public void resumeTask(@PathVariable String taskId) {
        schedulerService.resumeTask(taskId);
    }
    
    @DeleteMapping("/tasks/{taskId}")
    public void deleteTask(@PathVariable String taskId) {
        schedulerService.deleteTask(taskId);
    }
    
    @PostMapping("/tasks/{taskId}/dependencies")
    public void addTaskDependency(@PathVariable String taskId, @RequestBody Map<String, Object> request) {
        String dependsOnTaskId = (String) request.get("depends_on_task_id");
        String condition = (String) request.get("condition");
        int delaySeconds = ((Number) request.getOrDefault("delay_seconds", 0)).intValue();
        
        schedulerService.addTaskDependency(taskId, dependsOnTaskId, condition, delaySeconds);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
@EnableScheduling
public class DistributedTaskSchedulerApplication {
    public static void main(String[] args) {
        SpringApplication.run(DistributedTaskSchedulerApplication.class, args);
    }
}
```

## Scalability Considerations

### Task Scheduling
- **Distributed Schedulers**: Multiple scheduler nodes for high availability
- **Leader Election**: Elect a leader to avoid duplicate scheduling
- **Task Partitioning**: Partition tasks across scheduler nodes

### Task Execution
- **Worker Scaling**: Scale workers based on task load
- **Task Queues**: Use multiple Kafka partitions for task distribution
- **Resource Management**: Monitor and limit resource usage per task

### Fault Tolerance
- **Task Retries**: Implement exponential backoff for failed tasks
- **Dead Letter Queues**: Handle permanently failed tasks
- **Health Checks**: Monitor scheduler and worker health

## Capacity Planning

### Assumptions
- 100K scheduled tasks
- 10K task executions per minute
- Average task duration: 30 seconds
- Task payload size: 1KB

### Storage
- Task metadata: 100K * 1KB = 100MB
- Execution logs: 10K * 1KB * 1440 = 14GB/day
- Total: ~100MB + 14GB/day

### Servers
- Scheduler nodes: 3-5 instances
- Worker nodes: 20-50 instances
- Kafka brokers: 3-5 instances
- Database: 1 master + 2 read replicas
