# 10. Notification System (Push Notifications)

## Problem Statement

Design a notification system that supports:
- Push notifications to mobile devices
- Email notifications
- SMS notifications
- In-app notifications
- Notification preferences and opt-out
- Delivery tracking and analytics

## Requirements

### Functional Requirements
- Send push notifications to mobile apps
- Send email notifications
- Send SMS notifications
- Manage notification preferences
- Support notification templates
- Track delivery status and engagement
- A/B testing for notifications
- Rate limiting and throttling

### Non-Functional Requirements
- Deliver notifications within 5 seconds
- High availability (99.9%)
- Support 10M+ notifications per day
- Scalable to 100M+ users
- Handle multiple notification channels
- Delivery confirmation and retry logic

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Mobile    │    │   Web       │    │   Email     │
│   App       │    │   App       │    │   Client    │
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
│  Notification│  │  Template   │  │  Preference  │
│  Service     │  │  Service    │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Message     │
                    │  Queue       │
                    │  (RabbitMQ)  │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Push        │  │  Email          │  │  SMS         │
│  Service     │  │  Service        │  │  Service     │
│  (FCM/APNS)  │  │  (SendGrid)     │  │  (Twilio)    │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    push_token VARCHAR(500),
    device_type VARCHAR(20), -- 'ios', 'android', 'web'
    timezone VARCHAR(50) DEFAULT 'UTC',
    language VARCHAR(10) DEFAULT 'en',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Notification templates
CREATE TABLE notification_templates (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    type VARCHAR(20) NOT NULL, -- 'push', 'email', 'sms'
    subject VARCHAR(200),
    content TEXT NOT NULL,
    variables JSON, -- Template variables
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_type (type),
    INDEX idx_is_active (is_active)
);

-- Notification preferences
CREATE TABLE notification_preferences (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    notification_type VARCHAR(20) NOT NULL, -- 'push', 'email', 'sms'
    is_enabled BOOLEAN DEFAULT true,
    quiet_hours_start TIME,
    quiet_hours_end TIME,
    frequency_limit INT DEFAULT 10, -- max notifications per hour
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_user_type (user_id, notification_type),
    INDEX idx_user_id (user_id),
    INDEX idx_notification_type (notification_type)
);

-- Notifications queue
CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    template_id UUID REFERENCES notification_templates(id),
    type VARCHAR(20) NOT NULL, -- 'push', 'email', 'sms'
    subject VARCHAR(200),
    content TEXT NOT NULL,
    variables JSON,
    priority VARCHAR(10) DEFAULT 'normal', -- 'low', 'normal', 'high', 'urgent'
    scheduled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) DEFAULT 'pending', -- 'pending', 'sent', 'delivered', 'failed', 'cancelled'
    retry_count INT DEFAULT 0,
    max_retries INT DEFAULT 3,
    error_message TEXT,
    external_id VARCHAR(100), -- ID from external service (FCM, SendGrid, etc.)
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_status (status),
    INDEX idx_scheduled_at (scheduled_at),
    INDEX idx_type (type),
    INDEX idx_priority (priority)
);

-- Notification delivery logs
CREATE TABLE notification_delivery_logs (
    id UUID PRIMARY KEY,
    notification_id UUID NOT NULL REFERENCES notifications(id),
    status VARCHAR(20) NOT NULL, -- 'sent', 'delivered', 'opened', 'clicked', 'failed'
    external_id VARCHAR(100),
    error_message TEXT,
    metadata JSON,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_notification_id (notification_id),
    INDEX idx_status (status),
    INDEX idx_timestamp (timestamp)
);

-- Notification campaigns
CREATE TABLE notification_campaigns (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    description TEXT,
    template_id UUID NOT NULL REFERENCES notification_templates(id),
    target_audience JSON, -- User segmentation criteria
    scheduled_at TIMESTAMP,
    status VARCHAR(20) DEFAULT 'draft', -- 'draft', 'scheduled', 'running', 'completed', 'cancelled'
    total_recipients INT DEFAULT 0,
    sent_count INT DEFAULT 0,
    delivered_count INT DEFAULT 0,
    opened_count INT DEFAULT 0,
    clicked_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_status (status),
    INDEX idx_scheduled_at (scheduled_at)
);

-- A/B test groups
CREATE TABLE ab_test_groups (
    id UUID PRIMARY KEY,
    campaign_id UUID NOT NULL REFERENCES notification_campaigns(id),
    template_id UUID NOT NULL REFERENCES notification_templates(id),
    group_name VARCHAR(50) NOT NULL,
    percentage INT NOT NULL, -- Percentage of users in this group
    is_control BOOLEAN DEFAULT false,
    INDEX idx_campaign_id (campaign_id)
);
```

## Implementation

### Notification System Service

```java
package com.notification.system;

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
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.*;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.stream.Collectors;
import java.util.concurrent.CompletableFuture;

// Entity Classes
@Entity
@Table(name = "users")
@EntityListeners(AuditingEntityListener.class)
public class User {
    @Id
    private String id;
    
    @Column(unique = true, nullable = false)
    private String email;
    
    private String phone;
    private String pushToken;
    private String deviceType;
    private String timezone = "UTC";
    private String language = "en";
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public User() {}
    
    public User(String id, String email) {
        this.id = id;
        this.email = email;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    
    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }
    
    public String getPushToken() { return pushToken; }
    public void setPushToken(String pushToken) { this.pushToken = pushToken; }
    
    public String getDeviceType() { return deviceType; }
    public void setDeviceType(String deviceType) { this.deviceType = deviceType; }
    
    public String getTimezone() { return timezone; }
    public void setTimezone(String timezone) { this.timezone = timezone; }
    
    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "notification_templates")
@EntityListeners(AuditingEntityListener.class)
public class NotificationTemplate {
    @Id
    private String id;
    
    private String name;
    private String type; // 'push', 'email', 'sms'
    private String subject;
    
    @Column(columnDefinition = "TEXT")
    private String content;
    
    private String variables; // JSON string
    private boolean isActive = true;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public NotificationTemplate() {}
    
    public NotificationTemplate(String id, String name, String type, String content) {
        this.id = id;
        this.name = name;
        this.type = type;
        this.content = content;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getSubject() { return subject; }
    public void setSubject(String subject) { this.subject = subject; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getVariables() { return variables; }
    public void setVariables(String variables) { this.variables = variables; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "notification_preferences")
@EntityListeners(AuditingEntityListener.class)
public class NotificationPreference {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    private String notificationType; // 'push', 'email', 'sms'
    private boolean isEnabled = true;
    private LocalTime quietHoursStart;
    private LocalTime quietHoursEnd;
    private int frequencyLimit = 10; // max notifications per hour
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public NotificationPreference() {}
    
    public NotificationPreference(String id, User user, String notificationType) {
        this.id = id;
        this.user = user;
        this.notificationType = notificationType;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public String getNotificationType() { return notificationType; }
    public void setNotificationType(String notificationType) { this.notificationType = notificationType; }
    
    public boolean isEnabled() { return isEnabled; }
    public void setEnabled(boolean enabled) { isEnabled = enabled; }
    
    public LocalTime getQuietHoursStart() { return quietHoursStart; }
    public void setQuietHoursStart(LocalTime quietHoursStart) { this.quietHoursStart = quietHoursStart; }
    
    public LocalTime getQuietHoursEnd() { return quietHoursEnd; }
    public void setQuietHoursEnd(LocalTime quietHoursEnd) { this.quietHoursEnd = quietHoursEnd; }
    
    public int getFrequencyLimit() { return frequencyLimit; }
    public void setFrequencyLimit(int frequencyLimit) { this.frequencyLimit = frequencyLimit; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "notifications")
@EntityListeners(AuditingEntityListener.class)
public class Notification {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "template_id")
    private NotificationTemplate template;
    
    private String type; // 'push', 'email', 'sms'
    private String subject;
    
    @Column(columnDefinition = "TEXT")
    private String content;
    
    private String variables; // JSON string
    private String priority = "normal"; // 'low', 'normal', 'high', 'urgent'
    private LocalDateTime scheduledAt;
    private String status = "pending"; // 'pending', 'sent', 'delivered', 'failed', 'cancelled'
    private int retryCount = 0;
    private int maxRetries = 3;
    private String errorMessage;
    private String externalId; // ID from external service
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Notification() {}
    
    public Notification(String id, User user, String type, String content) {
        this.id = id;
        this.user = user;
        this.type = type;
        this.content = content;
        this.scheduledAt = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public NotificationTemplate getTemplate() { return template; }
    public void setTemplate(NotificationTemplate template) { this.template = template; }
    
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getSubject() { return subject; }
    public void setSubject(String subject) { this.subject = subject; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getVariables() { return variables; }
    public void setVariables(String variables) { this.variables = variables; }
    
    public String getPriority() { return priority; }
    public void setPriority(String priority) { this.priority = priority; }
    
    public LocalDateTime getScheduledAt() { return scheduledAt; }
    public void setScheduledAt(LocalDateTime scheduledAt) { this.scheduledAt = scheduledAt; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public int getRetryCount() { return retryCount; }
    public void setRetryCount(int retryCount) { this.retryCount = retryCount; }
    
    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    
    public String getExternalId() { return externalId; }
    public void setExternalId(String externalId) { this.externalId = externalId; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "notification_delivery_logs")
@EntityListeners(AuditingEntityListener.class)
public class NotificationDeliveryLog {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "notification_id", nullable = false)
    private Notification notification;
    
    private String status; // 'sent', 'delivered', 'opened', 'clicked', 'failed'
    private String externalId;
    private String errorMessage;
    private String metadata; // JSON string
    
    @CreatedDate
    private LocalDateTime timestamp;
    
    // Constructors, getters, setters
    public NotificationDeliveryLog() {}
    
    public NotificationDeliveryLog(String id, Notification notification, String status) {
        this.id = id;
        this.notification = notification;
        this.status = status;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Notification getNotification() { return notification; }
    public void setNotification(Notification notification) { this.notification = notification; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public String getExternalId() { return externalId; }
    public void setExternalId(String externalId) { this.externalId = externalId; }
    
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    
    public String getMetadata() { return metadata; }
    public void setMetadata(String metadata) { this.metadata = metadata; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}

// Service Classes
@Service
public class NotificationService {
    
    @Autowired
    private NotificationRepository notificationRepository;
    
    @Autowired
    private NotificationTemplateRepository templateRepository;
    
    @Autowired
    private NotificationPreferenceRepository preferenceRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private RabbitTemplate rabbitTemplate;
    
    @Autowired
    private PushNotificationService pushNotificationService;
    
    @Autowired
    private EmailNotificationService emailNotificationService;
    
    @Autowired
    private SmsNotificationService smsNotificationService;
    
    public Notification sendNotification(String userId, String templateId, Map<String, Object> variables) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        NotificationTemplate template = templateRepository.findById(templateId)
            .orElseThrow(() -> new RuntimeException("Template not found"));
        
        // Check user preferences
        NotificationPreference preference = preferenceRepository
            .findByUserIdAndNotificationType(userId, template.getType())
            .orElse(null);
        
        if (preference != null && !preference.isEnabled()) {
            throw new RuntimeException("User has disabled " + template.getType() + " notifications");
        }
        
        // Check quiet hours
        if (preference != null && isInQuietHours(preference)) {
            throw new RuntimeException("Notification blocked due to quiet hours");
        }
        
        // Check frequency limit
        if (preference != null && hasExceededFrequencyLimit(userId, template.getType(), preference.getFrequencyLimit())) {
            throw new RuntimeException("Frequency limit exceeded");
        }
        
        // Create notification
        Notification notification = new Notification();
        notification.setId(UUID.randomUUID().toString());
        notification.setUser(user);
        notification.setTemplate(template);
        notification.setType(template.getType());
        notification.setSubject(template.getSubject());
        notification.setContent(template.getContent());
        notification.setVariables(variables.toString()); // Convert to JSON string
        notification.setScheduledAt(LocalDateTime.now());
        
        Notification savedNotification = notificationRepository.save(notification);
        
        // Send to message queue for processing
        rabbitTemplate.convertAndSend("notification.queue", savedNotification);
        
        return savedNotification;
    }
    
    @RabbitListener(queues = "notification.queue")
    public void processNotification(Notification notification) {
        try {
            // Process notification based on type
            String externalId = null;
            
            switch (notification.getType()) {
                case "push":
                    externalId = pushNotificationService.sendPushNotification(notification);
                    break;
                case "email":
                    externalId = emailNotificationService.sendEmail(notification);
                    break;
                case "sms":
                    externalId = smsNotificationService.sendSms(notification);
                    break;
                default:
                    throw new RuntimeException("Unsupported notification type: " + notification.getType());
            }
            
            // Update notification status
            notification.setStatus("sent");
            notification.setExternalId(externalId);
            notificationRepository.save(notification);
            
            // Log delivery
            logDelivery(notification, "sent", externalId, null);
            
        } catch (Exception e) {
            // Handle failure
            notification.setStatus("failed");
            notification.setErrorMessage(e.getMessage());
            notification.setRetryCount(notification.getRetryCount() + 1);
            notificationRepository.save(notification);
            
            // Log failure
            logDelivery(notification, "failed", null, e.getMessage());
            
            // Retry if under limit
            if (notification.getRetryCount() < notification.getMaxRetries()) {
                // Schedule retry with exponential backoff
                scheduleRetry(notification);
            }
        }
    }
    
    public void updateDeliveryStatus(String externalId, String status, String metadata) {
        Optional<Notification> notificationOpt = notificationRepository.findByExternalId(externalId);
        if (notificationOpt.isPresent()) {
            Notification notification = notificationOpt.get();
            
            // Update notification status
            if ("delivered".equals(status) || "opened".equals(status) || "clicked".equals(status)) {
                notification.setStatus(status);
                notificationRepository.save(notification);
            }
            
            // Log delivery status
            logDelivery(notification, status, externalId, metadata);
        }
    }
    
    public List<Notification> getUserNotifications(String userId, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return notificationRepository.findByUserIdOrderByCreatedAtDesc(userId, pageable);
    }
    
    public Map<String, Object> getNotificationStats(String userId) {
        Map<String, Object> stats = new HashMap<>();
        
        long totalSent = notificationRepository.countByUserIdAndStatus(userId, "sent");
        long totalDelivered = notificationRepository.countByUserIdAndStatus(userId, "delivered");
        long totalOpened = notificationRepository.countByUserIdAndStatus(userId, "opened");
        long totalClicked = notificationRepository.countByUserIdAndStatus(userId, "clicked");
        
        stats.put("total_sent", totalSent);
        stats.put("total_delivered", totalDelivered);
        stats.put("total_opened", totalOpened);
        stats.put("total_clicked", totalClicked);
        stats.put("delivery_rate", totalSent > 0 ? (double) totalDelivered / totalSent : 0);
        stats.put("open_rate", totalDelivered > 0 ? (double) totalOpened / totalDelivered : 0);
        stats.put("click_rate", totalOpened > 0 ? (double) totalClicked / totalOpened : 0);
        
        return stats;
    }
    
    private boolean isInQuietHours(NotificationPreference preference) {
        if (preference.getQuietHoursStart() == null || preference.getQuietHoursEnd() == null) {
            return false;
        }
        
        LocalTime now = LocalTime.now();
        LocalTime start = preference.getQuietHoursStart();
        LocalTime end = preference.getQuietHoursEnd();
        
        if (start.isBefore(end)) {
            return now.isAfter(start) && now.isBefore(end);
        } else {
            // Quiet hours span midnight
            return now.isAfter(start) || now.isBefore(end);
        }
    }
    
    private boolean hasExceededFrequencyLimit(String userId, String notificationType, int limit) {
        LocalDateTime oneHourAgo = LocalDateTime.now().minusHours(1);
        long recentCount = notificationRepository.countByUserIdAndTypeAndCreatedAtAfter(userId, notificationType, oneHourAgo);
        return recentCount >= limit;
    }
    
    private void logDelivery(Notification notification, String status, String externalId, String metadata) {
        NotificationDeliveryLog log = new NotificationDeliveryLog();
        log.setId(UUID.randomUUID().toString());
        log.setNotification(notification);
        log.setStatus(status);
        log.setExternalId(externalId);
        log.setMetadata(metadata);
        
        // Save log (would need NotificationDeliveryLogRepository)
    }
    
    private void scheduleRetry(Notification notification) {
        // Schedule retry with exponential backoff
        long delay = (long) Math.pow(2, notification.getRetryCount()) * 1000; // 1s, 2s, 4s, 8s
        notification.setScheduledAt(LocalDateTime.now().plusSeconds(delay / 1000));
        notificationRepository.save(notification);
        
        // Send to retry queue
        rabbitTemplate.convertAndSend("notification.retry.queue", notification, msg -> {
            msg.getMessageProperties().setDelay((int) delay);
            return msg;
        });
    }
}

@Service
public class NotificationTemplateService {
    
    @Autowired
    private NotificationTemplateRepository templateRepository;
    
    public NotificationTemplate createTemplate(String name, String type, String subject, String content) {
        NotificationTemplate template = new NotificationTemplate();
        template.setId(UUID.randomUUID().toString());
        template.setName(name);
        template.setType(type);
        template.setSubject(subject);
        template.setContent(content);
        
        return templateRepository.save(template);
    }
    
    public NotificationTemplate getTemplate(String templateId) {
        return templateRepository.findById(templateId)
            .orElseThrow(() -> new RuntimeException("Template not found"));
    }
    
    public List<NotificationTemplate> getTemplatesByType(String type) {
        return templateRepository.findByTypeAndIsActiveTrue(type);
    }
    
    public NotificationTemplate updateTemplate(String templateId, String name, String subject, String content) {
        NotificationTemplate template = getTemplate(templateId);
        template.setName(name);
        template.setSubject(subject);
        template.setContent(content);
        
        return templateRepository.save(template);
    }
    
    public void deleteTemplate(String templateId) {
        NotificationTemplate template = getTemplate(templateId);
        template.setActive(false);
        templateRepository.save(template);
    }
}

@Service
public class NotificationPreferenceService {
    
    @Autowired
    private NotificationPreferenceRepository preferenceRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    public NotificationPreference updatePreference(String userId, String notificationType, 
                                                  boolean isEnabled, LocalTime quietStart, LocalTime quietEnd, int frequencyLimit) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        Optional<NotificationPreference> existingOpt = preferenceRepository
            .findByUserIdAndNotificationType(userId, notificationType);
        
        NotificationPreference preference;
        if (existingOpt.isPresent()) {
            preference = existingOpt.get();
        } else {
            preference = new NotificationPreference();
            preference.setId(UUID.randomUUID().toString());
            preference.setUser(user);
            preference.setNotificationType(notificationType);
        }
        
        preference.setEnabled(isEnabled);
        preference.setQuietHoursStart(quietStart);
        preference.setQuietHoursEnd(quietEnd);
        preference.setFrequencyLimit(frequencyLimit);
        
        return preferenceRepository.save(preference);
    }
    
    public List<NotificationPreference> getUserPreferences(String userId) {
        return preferenceRepository.findByUserId(userId);
    }
    
    public NotificationPreference getPreference(String userId, String notificationType) {
        return preferenceRepository.findByUserIdAndNotificationType(userId, notificationType)
            .orElse(null);
    }
}

// External Service Integrations
@Service
public class PushNotificationService {
    
    public String sendPushNotification(Notification notification) {
        // Integration with FCM (Firebase Cloud Messaging) or APNS (Apple Push Notification Service)
        // This is a simplified implementation
        
        String pushToken = notification.getUser().getPushToken();
        if (pushToken == null || pushToken.isEmpty()) {
            throw new RuntimeException("User does not have a push token");
        }
        
        // Send push notification via FCM/APNS
        String externalId = UUID.randomUUID().toString(); // Mock external ID
        
        // In real implementation, make HTTP request to FCM/APNS
        // FCM example:
        // POST https://fcm.googleapis.com/fcm/send
        // Headers: Authorization: key=YOUR_SERVER_KEY
        // Body: {
        //   "to": pushToken,
        //   "notification": {
        //     "title": notification.getSubject(),
        //     "body": notification.getContent()
        //   }
        // }
        
        return externalId;
    }
}

@Service
public class EmailNotificationService {
    
    public String sendEmail(Notification notification) {
        // Integration with email service provider (SendGrid, AWS SES, etc.)
        // This is a simplified implementation
        
        String email = notification.getUser().getEmail();
        if (email == null || email.isEmpty()) {
            throw new RuntimeException("User does not have an email address");
        }
        
        // Send email via SendGrid/SES
        String externalId = UUID.randomUUID().toString(); // Mock external ID
        
        // In real implementation, make HTTP request to email service
        // SendGrid example:
        // POST https://api.sendgrid.com/v3/mail/send
        // Headers: Authorization: Bearer YOUR_API_KEY
        // Body: {
        //   "personalizations": [{
        //     "to": [{"email": email}]
        //   }],
        //   "from": {"email": "noreply@yourapp.com"},
        //   "subject": notification.getSubject(),
        //   "content": [{
        //     "type": "text/html",
        //     "value": notification.getContent()
        //   }]
        // }
        
        return externalId;
    }
}

@Service
public class SmsNotificationService {
    
    public String sendSms(Notification notification) {
        // Integration with SMS service provider (Twilio, AWS SNS, etc.)
        // This is a simplified implementation
        
        String phone = notification.getUser().getPhone();
        if (phone == null || phone.isEmpty()) {
            throw new RuntimeException("User does not have a phone number");
        }
        
        // Send SMS via Twilio/SNS
        String externalId = UUID.randomUUID().toString(); // Mock external ID
        
        // In real implementation, make HTTP request to SMS service
        // Twilio example:
        // POST https://api.twilio.com/2010-04-01/Accounts/YOUR_ACCOUNT_SID/Messages.json
        // Body: {
        //   "To": phone,
        //   "From": "YOUR_TWILIO_NUMBER",
        //   "Body": notification.getContent()
        // }
        
        return externalId;
    }
}

// Repository Interfaces
@Repository
public interface UserRepository extends JpaRepository<User, String> {
    Optional<User> findByEmail(String email);
}

@Repository
public interface NotificationTemplateRepository extends JpaRepository<NotificationTemplate, String> {
    List<NotificationTemplate> findByTypeAndIsActiveTrue(String type);
}

@Repository
public interface NotificationPreferenceRepository extends JpaRepository<NotificationPreference, String> {
    Optional<NotificationPreference> findByUserIdAndNotificationType(String userId, String notificationType);
    List<NotificationPreference> findByUserId(String userId);
}

@Repository
public interface NotificationRepository extends JpaRepository<Notification, String> {
    List<Notification> findByUserIdOrderByCreatedAtDesc(String userId, Pageable pageable);
    Optional<Notification> findByExternalId(String externalId);
    long countByUserIdAndStatus(String userId, String status);
    long countByUserIdAndTypeAndCreatedAtAfter(String userId, String type, LocalDateTime createdAt);
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class NotificationController {
    
    @Autowired
    private NotificationService notificationService;
    
    @Autowired
    private NotificationTemplateService templateService;
    
    @Autowired
    private NotificationPreferenceService preferenceService;
    
    @PostMapping("/notifications/send")
    public Notification sendNotification(@RequestBody Map<String, Object> request) {
        String userId = (String) request.get("user_id");
        String templateId = (String) request.get("template_id");
        @SuppressWarnings("unchecked")
        Map<String, Object> variables = (Map<String, Object>) request.get("variables");
        
        return notificationService.sendNotification(userId, templateId, variables);
    }
    
    @GetMapping("/notifications/{userId}")
    public List<Notification> getUserNotifications(
            @PathVariable String userId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return notificationService.getUserNotifications(userId, limit, offset);
    }
    
    @GetMapping("/notifications/{userId}/stats")
    public Map<String, Object> getNotificationStats(@PathVariable String userId) {
        return notificationService.getNotificationStats(userId);
    }
    
    @PostMapping("/templates")
    public NotificationTemplate createTemplate(@RequestBody Map<String, String> request) {
        String name = request.get("name");
        String type = request.get("type");
        String subject = request.get("subject");
        String content = request.get("content");
        
        return templateService.createTemplate(name, type, subject, content);
    }
    
    @GetMapping("/templates/{templateId}")
    public NotificationTemplate getTemplate(@PathVariable String templateId) {
        return templateService.getTemplate(templateId);
    }
    
    @GetMapping("/templates")
    public List<NotificationTemplate> getTemplatesByType(@RequestParam String type) {
        return templateService.getTemplatesByType(type);
    }
    
    @PutMapping("/preferences/{userId}")
    public NotificationPreference updatePreference(
            @PathVariable String userId,
            @RequestParam String notificationType,
            @RequestParam boolean isEnabled,
            @RequestParam(required = false) String quietStart,
            @RequestParam(required = false) String quietEnd,
            @RequestParam(defaultValue = "10") int frequencyLimit) {
        
        LocalTime quietStartTime = quietStart != null ? LocalTime.parse(quietStart) : null;
        LocalTime quietEndTime = quietEnd != null ? LocalTime.parse(quietEnd) : null;
        
        return preferenceService.updatePreference(userId, notificationType, isEnabled, 
                                                 quietStartTime, quietEndTime, frequencyLimit);
    }
    
    @GetMapping("/preferences/{userId}")
    public List<NotificationPreference> getUserPreferences(@PathVariable String userId) {
        return preferenceService.getUserPreferences(userId);
    }
    
    @PostMapping("/webhooks/delivery")
    public void handleDeliveryWebhook(@RequestBody Map<String, Object> webhook) {
        String externalId = (String) webhook.get("external_id");
        String status = (String) webhook.get("status");
        String metadata = webhook.get("metadata").toString();
        
        notificationService.updateDeliveryStatus(externalId, status, metadata);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
@EnableScheduling
public class NotificationSystemApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationSystemApplication.class, args);
    }
}
```

## Scalability Considerations

### Message Queue Scaling
- **RabbitMQ Clustering**: Use RabbitMQ clusters for high availability
- **Queue Partitioning**: Partition queues by notification type
- **Dead Letter Queues**: Handle failed notifications gracefully

### External Service Integration
- **Rate Limiting**: Respect external service rate limits
- **Circuit Breaker**: Implement circuit breaker pattern
- **Retry Logic**: Exponential backoff for failed requests

### Performance Optimization
- **Batch Processing**: Batch notifications for efficiency
- **Caching**: Cache user preferences and templates
- **Async Processing**: Process notifications asynchronously

## Capacity Planning

### Assumptions
- 10M notifications per day
- 100M users
- 3 notification types (push, email, SMS)
- Average processing time: 100ms per notification

### Throughput
- Peak notifications: 1000 per second
- Average notifications: 115 per second
- Processing capacity needed: 2000 per second

### Storage
- Notifications: 10M * 1KB = 10GB per day
- Delivery logs: 10M * 0.5KB = 5GB per day
- Templates and preferences: 100M * 0.1KB = 10GB
- Total: ~25GB per day + 10GB base

### Servers
- API servers: 20+ instances
- Message queue: 5 RabbitMQ nodes
- External service workers: 50+ instances
- Database: 1 master + 5 read replicas
