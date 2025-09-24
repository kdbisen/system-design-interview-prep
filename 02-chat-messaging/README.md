# 2. Chat/Messaging System

## Problem Statement

Design a real-time chat/messaging system like WhatsApp or Slack that supports:
- One-on-one messaging
- Group messaging
- Real-time message delivery
- Message history
- Online/offline status
- File sharing

## Requirements

### Functional Requirements
- Send/receive messages in real-time
- One-on-one and group conversations
- Message history and search
- User presence (online/offline)
- File and media sharing
- Push notifications
- Message status (sent, delivered, read)

### Non-Functional Requirements
- Low latency (< 100ms for message delivery)
- High availability (99.9%)
- Scalable to 100M users
- Support 1M concurrent connections
- Message persistence
- Real-time synchronization

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Mobile    │    │   Web       │    │   Desktop   │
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
                    │  API        │
                    │  Gateway    │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Message     │  │  Presence    │  │  Notification│
│  Service     │  │  Service     │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  WebSocket   │
                    │  Manager     │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Message     │  │  User           │  │  File        │
│  Database    │  │  Database       │  │  Storage     │
│  (Cassandra) │  │  (PostgreSQL)   │  │  (S3)        │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **API Gateway**: Route requests and handle authentication
2. **Message Service**: Handle message CRUD operations
3. **Presence Service**: Track user online/offline status
4. **Notification Service**: Send push notifications
5. **WebSocket Manager**: Manage real-time connections
6. **Message Queue**: Handle message delivery asynchronously

### Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    display_name VARCHAR(100),
    avatar_url TEXT,
    status VARCHAR(20) DEFAULT 'offline',
    last_seen TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Conversations table
CREATE TABLE conversations (
    id UUID PRIMARY KEY,
    name VARCHAR(100),
    type VARCHAR(20) NOT NULL, -- 'direct' or 'group'
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Conversation participants
CREATE TABLE conversation_participants (
    conversation_id UUID REFERENCES conversations(id),
    user_id UUID REFERENCES users(id),
    joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_read_message_id UUID,
    PRIMARY KEY (conversation_id, user_id)
);

-- Messages table (partitioned by conversation_id)
CREATE TABLE messages (
    id UUID PRIMARY KEY,
    conversation_id UUID NOT NULL,
    sender_id UUID NOT NULL REFERENCES users(id),
    content TEXT,
    message_type VARCHAR(20) DEFAULT 'text', -- 'text', 'image', 'file', 'system'
    file_url TEXT,
    file_size BIGINT,
    reply_to_message_id UUID,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Message delivery status
CREATE TABLE message_delivery_status (
    message_id UUID REFERENCES messages(id),
    user_id UUID REFERENCES users(id),
    status VARCHAR(20) NOT NULL, -- 'sent', 'delivered', 'read'
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (message_id, user_id)
);

-- User sessions for WebSocket connections
CREATE TABLE user_sessions (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    device_id VARCHAR(100),
    device_type VARCHAR(20), -- 'mobile', 'web', 'desktop'
    connection_id VARCHAR(100),
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_activity TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### API Design

```http
# Authentication
POST /api/v1/auth/login
{
    "username": "user123",
    "password": "password123"
}

# Get conversations
GET /api/v1/conversations
Response:
{
    "conversations": [
        {
            "id": "conv-123",
            "name": "John Doe",
            "type": "direct",
            "last_message": {
                "id": "msg-456",
                "content": "Hello!",
                "sender": "user123",
                "timestamp": "2024-01-01T12:00:00Z"
            },
            "unread_count": 3
        }
    ]
}

# Get messages
GET /api/v1/conversations/{conversation_id}/messages?limit=50&offset=0
Response:
{
    "messages": [
        {
            "id": "msg-123",
            "content": "Hello!",
            "sender_id": "user123",
            "message_type": "text",
            "created_at": "2024-01-01T12:00:00Z",
            "delivery_status": {
                "sent": true,
                "delivered": true,
                "read": false
            }
        }
    ],
    "has_more": true
}

# Send message
POST /api/v1/conversations/{conversation_id}/messages
{
    "content": "Hello!",
    "message_type": "text",
    "reply_to_message_id": "msg-456"
}

# WebSocket connection
WS /ws?token=jwt_token
```

## Implementation

### Message Service

```python
import asyncio
import json
import uuid
from datetime import datetime
from typing import List, Optional
import asyncpg
import redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from pydantic import BaseModel
import jwt

class MessageService:
    def __init__(self):
        self.db_pool = None
        self.redis_client = redis.Redis(host='localhost', port=6379, db=0)
        self.active_connections = {}  # user_id -> WebSocket
        
    async def init_db(self):
        self.db_pool = await asyncpg.create_pool(
            host='localhost',
            port=5432,
            user='user',
            password='password',
            database='chat_db',
            min_size=10,
            max_size=20
        )
    
    async def create_conversation(self, user_id: str, participant_ids: List[str], 
                                conversation_type: str = "direct", name: str = None):
        conversation_id = str(uuid.uuid4())
        
        async with self.db_pool.acquire() as conn:
            async with conn.transaction():
                # Create conversation
                await conn.execute("""
                    INSERT INTO conversations (id, name, type, created_by)
                    VALUES ($1, $2, $3, $4)
                """, conversation_id, name, conversation_type, user_id)
                
                # Add participants
                all_participants = [user_id] + participant_ids
                for participant_id in all_participants:
                    await conn.execute("""
                        INSERT INTO conversation_participants (conversation_id, user_id)
                        VALUES ($1, $2)
                    """, conversation_id, participant_id)
        
        return conversation_id
    
    async def send_message(self, conversation_id: str, sender_id: str, 
                          content: str, message_type: str = "text", 
                          reply_to_message_id: str = None):
        message_id = str(uuid.uuid4())
        timestamp = datetime.utcnow()
        
        async with self.db_pool.acquire() as conn:
            # Insert message
            await conn.execute("""
                INSERT INTO messages (id, conversation_id, sender_id, content, 
                                    message_type, reply_to_message_id, created_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
            """, message_id, conversation_id, sender_id, content, 
               message_type, reply_to_message_id, timestamp)
            
            # Get conversation participants
            participants = await conn.fetch("""
                SELECT user_id FROM conversation_participants 
                WHERE conversation_id = $1
            """, conversation_id)
            
            # Create delivery status for each participant
            for participant in participants:
                await conn.execute("""
                    INSERT INTO message_delivery_status (message_id, user_id, status)
                    VALUES ($1, $2, 'sent')
                """, message_id, participant['user_id'])
        
        # Notify participants
        await self.notify_participants(conversation_id, message_id, sender_id)
        
        return message_id
    
    async def get_messages(self, conversation_id: str, limit: int = 50, 
                          offset: int = 0) -> List[dict]:
        async with self.db_pool.acquire() as conn:
            messages = await conn.fetch("""
                SELECT m.id, m.content, m.sender_id, m.message_type, 
                       m.reply_to_message_id, m.created_at,
                       u.display_name as sender_name
                FROM messages m
                JOIN users u ON m.sender_id = u.id
                WHERE m.conversation_id = $1
                ORDER BY m.created_at DESC
                LIMIT $2 OFFSET $3
            """, conversation_id, limit, offset)
            
            return [dict(msg) for msg in messages]
    
    async def mark_message_as_read(self, message_id: str, user_id: str):
        async with self.db_pool.acquire() as conn:
            await conn.execute("""
                UPDATE message_delivery_status 
                SET status = 'read', timestamp = $1
                WHERE message_id = $2 AND user_id = $3
            """, datetime.utcnow(), message_id, user_id)
    
    async def notify_participants(self, conversation_id: str, message_id: str, 
                                 sender_id: str):
        # Get conversation participants
        async with self.db_pool.acquire() as conn:
            participants = await conn.fetch("""
                SELECT user_id FROM conversation_participants 
                WHERE conversation_id = $1 AND user_id != $2
            """, conversation_id, sender_id)
        
        # Send WebSocket notification to online participants
        for participant in participants:
            user_id = participant['user_id']
            if user_id in self.active_connections:
                websocket = self.active_connections[user_id]
                try:
                    await websocket.send_text(json.dumps({
                        "type": "new_message",
                        "conversation_id": conversation_id,
                        "message_id": message_id
                    }))
                except:
                    # Remove disconnected connection
                    del self.active_connections[user_id]
    
    async def connect_websocket(self, websocket: WebSocket, user_id: str):
        await websocket.accept()
        self.active_connections[user_id] = websocket
        
        # Update user status to online
        await self.update_user_status(user_id, "online")
        
        try:
            while True:
                data = await websocket.receive_text()
                message_data = json.loads(data)
                
                if message_data["type"] == "mark_read":
                    await self.mark_message_as_read(
                        message_data["message_id"], user_id
                    )
                elif message_data["type"] == "typing":
                    await self.broadcast_typing(
                        message_data["conversation_id"], user_id
                    )
        except WebSocketDisconnect:
            del self.active_connections[user_id]
            await self.update_user_status(user_id, "offline")
    
    async def update_user_status(self, user_id: str, status: str):
        async with self.db_pool.acquire() as conn:
            await conn.execute("""
                UPDATE users SET status = $1, last_seen = $2 WHERE id = $3
            """, status, datetime.utcnow(), user_id)
    
    async def broadcast_typing(self, conversation_id: str, user_id: str):
        # Notify other participants about typing status
        async with self.db_pool.acquire() as conn:
            participants = await conn.fetch("""
                SELECT user_id FROM conversation_participants 
                WHERE conversation_id = $1 AND user_id != $2
            """, conversation_id, user_id)
        
        for participant in participants:
            participant_id = participant['user_id']
            if participant_id in self.active_connections:
                websocket = self.active_connections[participant_id]
                try:
                    await websocket.send_text(json.dumps({
                        "type": "typing",
                        "conversation_id": conversation_id,
                        "user_id": user_id
                    }))
                except:
                    del self.active_connections[participant_id]

# FastAPI Application
app = FastAPI()
message_service = MessageService()

@app.on_event("startup")
async def startup():
    await message_service.init_db()

@app.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: str):
    await message_service.connect_websocket(websocket, user_id)

@app.post("/api/v1/conversations")
async def create_conversation(
    user_id: str,
    participant_ids: List[str],
    conversation_type: str = "direct",
    name: str = None
):
    conversation_id = await message_service.create_conversation(
        user_id, participant_ids, conversation_type, name
    )
    return {"conversation_id": conversation_id}

@app.post("/api/v1/conversations/{conversation_id}/messages")
async def send_message(
    conversation_id: str,
    sender_id: str,
    content: str,
    message_type: str = "text"
):
    message_id = await message_service.send_message(
        conversation_id, sender_id, content, message_type
    )
    return {"message_id": message_id}

@app.get("/api/v1/conversations/{conversation_id}/messages")
async def get_messages(
    conversation_id: str,
    limit: int = 50,
    offset: int = 0
):
    messages = await message_service.get_messages(
        conversation_id, limit, offset
    )
    return {"messages": messages}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
```

## Scalability Considerations

### Database Scaling
- **Read Replicas**: Use read replicas for message history queries
- **Sharding**: Shard messages by conversation_id
- **Partitioning**: Partition message tables by date

### Real-time Communication
- **WebSocket Clusters**: Use Redis Pub/Sub for cross-server communication
- **Connection Pooling**: Manage WebSocket connections efficiently
- **Load Balancing**: Use sticky sessions for WebSocket connections

### Caching Strategy
- **Redis**: Cache recent messages and user presence
- **CDN**: Cache media files and avatars
- **Message Queues**: Use Redis Streams for reliable message delivery

### Performance Optimizations
- **Message Batching**: Batch database writes
- **Async Processing**: Process notifications asynchronously
- **Connection Management**: Implement connection pooling

## Capacity Planning

### Assumptions
- 100M users
- 1M concurrent connections
- 10B messages per day
- Average message size: 100 bytes

### Storage
- Messages: 10B * 100 bytes = 1TB per day
- User data: 100M * 1KB = 100GB
- Total: ~1.1TB per day

### Bandwidth
- Real-time messages: 1M * 100 bytes = 100MB/s
- Message history: 10B * 100 bytes / 86400 = 11.6MB/s
- Total: ~112MB/s

### Servers
- WebSocket servers: 50-100 instances
- Database: 1 master + 5 read replicas
- Redis: 3 instances (cluster)
- Message queue: 3 instances
