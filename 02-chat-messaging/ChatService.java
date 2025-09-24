package com.chat.service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.socket.*;
import org.springframework.web.socket.config.annotation.*;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.time.LocalDateTime;
import java.util.stream.Collectors;

// Message DTOs
class Message {
    private String id;
    private String conversationId;
    private String senderId;
    private String content;
    private String messageType;
    private String replyToMessageId;
    private LocalDateTime createdAt;
    private Map<String, String> deliveryStatus;
    
    // Constructors, getters, setters
    public Message() {}
    
    public Message(String id, String conversationId, String senderId, String content) {
        this.id = id;
        this.conversationId = conversationId;
        this.senderId = senderId;
        this.content = content;
        this.messageType = "text";
        this.createdAt = LocalDateTime.now();
        this.deliveryStatus = new HashMap<>();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getConversationId() { return conversationId; }
    public void setConversationId(String conversationId) { this.conversationId = conversationId; }
    
    public String getSenderId() { return senderId; }
    public void setSenderId(String senderId) { this.senderId = senderId; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getMessageType() { return messageType; }
    public void setMessageType(String messageType) { this.messageType = messageType; }
    
    public String getReplyToMessageId() { return replyToMessageId; }
    public void setReplyToMessageId(String replyToMessageId) { this.replyToMessageId = replyToMessageId; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public Map<String, String> getDeliveryStatus() { return deliveryStatus; }
    public void setDeliveryStatus(Map<String, String> deliveryStatus) { this.deliveryStatus = deliveryStatus; }
}

class Conversation {
    private String id;
    private String name;
    private String type;
    private String createdBy;
    private LocalDateTime createdAt;
    private List<String> participants;
    
    public Conversation() {}
    
    public Conversation(String id, String name, String type, String createdBy) {
        this.id = id;
        this.name = name;
        this.type = type;
        this.createdBy = createdBy;
        this.createdAt = LocalDateTime.now();
        this.participants = new ArrayList<>();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public List<String> getParticipants() { return participants; }
    public void setParticipants(List<String> participants) { this.participants = participants; }
}

class User {
    private String id;
    private String username;
    private String email;
    private String displayName;
    private String status;
    private LocalDateTime lastSeen;
    
    public User() {}
    
    public User(String id, String username, String email) {
        this.id = id;
        this.username = username;
        this.email = email;
        this.status = "offline";
        this.lastSeen = LocalDateTime.now();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    
    public String getDisplayName() { return displayName; }
    public void setDisplayName(String displayName) { this.displayName = displayName; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public LocalDateTime getLastSeen() { return lastSeen; }
    public void setLastSeen(LocalDateTime lastSeen) { this.lastSeen = lastSeen; }
}

// WebSocket Handler
@Component
public class ChatWebSocketHandler extends TextWebSocketHandler {
    
    private final Map<String, WebSocketSession> activeConnections = new ConcurrentHashMap<>();
    private final ChatService chatService;
    
    public ChatWebSocketHandler(ChatService chatService) {
        this.chatService = chatService;
    }
    
    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        String userId = getUserIdFromSession(session);
        activeConnections.put(userId, session);
        chatService.updateUserStatus(userId, "online");
        
        // Send welcome message
        session.sendMessage(new TextMessage("Connected to chat service"));
    }
    
    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        String userId = getUserIdFromSession(session);
        String payload = message.getPayload();
        
        // Parse message type and handle accordingly
        if (payload.startsWith("MESSAGE:")) {
            handleNewMessage(userId, payload.substring(8));
        } else if (payload.startsWith("TYPING:")) {
            handleTyping(userId, payload.substring(7));
        } else if (payload.startsWith("READ:")) {
            handleMessageRead(userId, payload.substring(5));
        }
    }
    
    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        String userId = getUserIdFromSession(session);
        activeConnections.remove(userId);
        chatService.updateUserStatus(userId, "offline");
    }
    
    private String getUserIdFromSession(WebSocketSession session) {
        // Extract user ID from session attributes or query parameters
        return (String) session.getAttributes().get("userId");
    }
    
    private void handleNewMessage(String senderId, String messageData) {
        // Parse message data and send to chat service
        String[] parts = messageData.split(":", 2);
        String conversationId = parts[0];
        String content = parts[1];
        
        chatService.sendMessage(conversationId, senderId, content);
    }
    
    private void handleTyping(String userId, String conversationId) {
        chatService.broadcastTyping(conversationId, userId);
    }
    
    private void handleMessageRead(String userId, String messageId) {
        chatService.markMessageAsRead(messageId, userId);
    }
    
    public void sendMessageToUser(String userId, String message) {
        WebSocketSession session = activeConnections.get(userId);
        if (session != null && session.isOpen()) {
            try {
                session.sendMessage(new TextMessage(message));
            } catch (Exception e) {
                activeConnections.remove(userId);
            }
        }
    }
    
    public void broadcastToConversation(String conversationId, String message, String excludeUserId) {
        chatService.getConversationParticipants(conversationId)
            .stream()
            .filter(userId -> !userId.equals(excludeUserId))
            .forEach(userId -> sendMessageToUser(userId, message));
    }
}

// Chat Service
@Service
public class ChatService {
    
    private final Map<String, Conversation> conversations = new ConcurrentHashMap<>();
    private final Map<String, List<Message>> messages = new ConcurrentHashMap<>();
    private final Map<String, User> users = new ConcurrentHashMap<>();
    private final ChatWebSocketHandler webSocketHandler;
    
    public ChatService(ChatWebSocketHandler webSocketHandler) {
        this.webSocketHandler = webSocketHandler;
    }
    
    public String createConversation(String name, String type, String createdBy, List<String> participantIds) {
        String conversationId = UUID.randomUUID().toString();
        Conversation conversation = new Conversation(conversationId, name, type, createdBy);
        
        List<String> allParticipants = new ArrayList<>();
        allParticipants.add(createdBy);
        allParticipants.addAll(participantIds);
        conversation.setParticipants(allParticipants);
        
        conversations.put(conversationId, conversation);
        messages.put(conversationId, new ArrayList<>());
        
        return conversationId;
    }
    
    public String sendMessage(String conversationId, String senderId, String content) {
        Conversation conversation = conversations.get(conversationId);
        if (conversation == null) {
            throw new RuntimeException("Conversation not found");
        }
        
        if (!conversation.getParticipants().contains(senderId)) {
            throw new RuntimeException("User not authorized to send messages to this conversation");
        }
        
        String messageId = UUID.randomUUID().toString();
        Message message = new Message(messageId, conversationId, senderId, content);
        
        messages.get(conversationId).add(message);
        
        // Notify all participants
        notifyParticipants(conversationId, message);
        
        return messageId;
    }
    
    public List<Message> getMessages(String conversationId, int limit, int offset) {
        List<Message> conversationMessages = messages.get(conversationId);
        if (conversationMessages == null) {
            return new ArrayList<>();
        }
        
        return conversationMessages.stream()
            .sorted((m1, m2) -> m2.getCreatedAt().compareTo(m1.getCreatedAt()))
            .skip(offset)
            .limit(limit)
            .collect(Collectors.toList());
    }
    
    public void markMessageAsRead(String messageId, String userId) {
        // Find message and update read status
        messages.values().stream()
            .flatMap(List::stream)
            .filter(message -> message.getId().equals(messageId))
            .findFirst()
            .ifPresent(message -> {
                message.getDeliveryStatus().put(userId, "read");
                
                // Notify sender about read status
                webSocketHandler.sendMessageToUser(message.getSenderId(), 
                    "READ_STATUS:" + messageId + ":" + userId);
            });
    }
    
    public void updateUserStatus(String userId, String status) {
        User user = users.get(userId);
        if (user != null) {
            user.setStatus(status);
            user.setLastSeen(LocalDateTime.now());
        }
    }
    
    public void broadcastTyping(String conversationId, String userId) {
        String typingMessage = "TYPING:" + conversationId + ":" + userId;
        webSocketHandler.broadcastToConversation(conversationId, typingMessage, userId);
    }
    
    private void notifyParticipants(String conversationId, Message message) {
        Conversation conversation = conversations.get(conversationId);
        if (conversation != null) {
            String notificationMessage = "NEW_MESSAGE:" + message.getId() + ":" + 
                message.getConversationId() + ":" + message.getSenderId() + ":" + message.getContent();
            
            webSocketHandler.broadcastToConversation(conversationId, notificationMessage, message.getSenderId());
        }
    }
    
    public List<String> getConversationParticipants(String conversationId) {
        Conversation conversation = conversations.get(conversationId);
        return conversation != null ? conversation.getParticipants() : new ArrayList<>();
    }
    
    public List<Conversation> getUserConversations(String userId) {
        return conversations.values().stream()
            .filter(conversation -> conversation.getParticipants().contains(userId))
            .collect(Collectors.toList());
    }
    
    public User createUser(String username, String email, String displayName) {
        String userId = UUID.randomUUID().toString();
        User user = new User(userId, username, email);
        user.setDisplayName(displayName);
        users.put(userId, user);
        return user;
    }
    
    public User getUser(String userId) {
        return users.get(userId);
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class ChatController {
    
    private final ChatService chatService;
    
    public ChatController(ChatService chatService) {
        this.chatService = chatService;
    }
    
    @PostMapping("/conversations")
    public Map<String, String> createConversation(@RequestBody Map<String, Object> request) {
        String name = (String) request.get("name");
        String type = (String) request.getOrDefault("type", "direct");
        String createdBy = (String) request.get("createdBy");
        @SuppressWarnings("unchecked")
        List<String> participantIds = (List<String>) request.get("participantIds");
        
        String conversationId = chatService.createConversation(name, type, createdBy, participantIds);
        
        Map<String, String> response = new HashMap<>();
        response.put("conversationId", conversationId);
        return response;
    }
    
    @PostMapping("/conversations/{conversationId}/messages")
    public Map<String, String> sendMessage(
            @PathVariable String conversationId,
            @RequestBody Map<String, String> request) {
        
        String senderId = request.get("senderId");
        String content = request.get("content");
        
        String messageId = chatService.sendMessage(conversationId, senderId, content);
        
        Map<String, String> response = new HashMap<>();
        response.put("messageId", messageId);
        return response;
    }
    
    @GetMapping("/conversations/{conversationId}/messages")
    public Map<String, Object> getMessages(
            @PathVariable String conversationId,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        List<Message> messages = chatService.getMessages(conversationId, limit, offset);
        
        Map<String, Object> response = new HashMap<>();
        response.put("messages", messages);
        response.put("hasMore", messages.size() == limit);
        return response;
    }
    
    @GetMapping("/users/{userId}/conversations")
    public List<Conversation> getUserConversations(@PathVariable String userId) {
        return chatService.getUserConversations(userId);
    }
    
    @PostMapping("/users")
    public User createUser(@RequestBody Map<String, String> request) {
        String username = request.get("username");
        String email = request.get("email");
        String displayName = request.get("displayName");
        
        return chatService.createUser(username, email, displayName);
    }
    
    @GetMapping("/users/{userId}")
    public User getUser(@PathVariable String userId) {
        return chatService.getUser(userId);
    }
}

// WebSocket Configuration
@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {
    
    private final ChatWebSocketHandler chatWebSocketHandler;
    
    public WebSocketConfig(ChatWebSocketHandler chatWebSocketHandler) {
        this.chatWebSocketHandler = chatWebSocketHandler;
    }
    
    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(chatWebSocketHandler, "/ws/chat")
                .setAllowedOrigins("*");
    }
}

// Main Application
@SpringBootApplication
public class ChatApplication {
    public static void main(String[] args) {
        SpringApplication.run(ChatApplication.class, args);
    }
}
