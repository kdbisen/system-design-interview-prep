# 1. URL Shortener (TinyURL)

## Problem Statement

Design a URL shortener service like TinyURL that can:
- Take a long URL and return a short URL
- Redirect users from short URL to original URL
- Handle high traffic and scale to millions of users

## Requirements

### Functional Requirements
- Shorten long URLs to short URLs
- Redirect short URLs to original URLs
- Custom short URLs (optional)
- Analytics on URL usage
- URL expiration (optional)

### Non-Functional Requirements
- High availability (99.9%)
- Low latency (< 100ms for redirects)
- Scalable to handle 100M URLs
- 100:1 read/write ratio
- 6-character short URLs

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client    │───▶│  Load       │───▶│  Web        │
│             │    │  Balancer   │    │  Servers    │
└─────────────┘    └─────────────┘    └─────────────┘
                                              │
                                              ▼
                    ┌─────────────┐    ┌─────────────┐
                    │  Database   │◀───│  Cache      │
                    │  (MySQL)    │    │  (Redis)    │
                    └─────────────┘    └─────────────┘
```

## Low-Level Design

### Components

1. **Web Servers**: Handle HTTP requests
2. **Load Balancer**: Distribute traffic
3. **URL Service**: Core business logic
4. **Database**: Store URL mappings
5. **Cache**: Store frequently accessed URLs
6. **Analytics Service**: Track usage statistics

### Database Schema

```sql
-- URLs table
CREATE TABLE urls (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    short_code VARCHAR(6) UNIQUE NOT NULL,
    original_url TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP NULL,
    user_id BIGINT,
    click_count INT DEFAULT 0,
    INDEX idx_short_code (short_code),
    INDEX idx_user_id (user_id)
);

-- Analytics table
CREATE TABLE url_analytics (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    short_code VARCHAR(6) NOT NULL,
    ip_address VARCHAR(45),
    user_agent TEXT,
    referer TEXT,
    clicked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_short_code (short_code),
    INDEX idx_clicked_at (clicked_at)
);
```

### API Design

```http
POST /api/v1/shorten
Content-Type: application/json

{
    "url": "https://example.com/very/long/url",
    "custom_code": "optional",
    "expires_in": 3600
}

Response:
{
    "short_url": "https://short.ly/abc123",
    "original_url": "https://example.com/very/long/url",
    "expires_at": "2024-01-01T12:00:00Z"
}

GET /{short_code}
Response: 302 Redirect to original URL

GET /api/v1/analytics/{short_code}
Response:
{
    "short_code": "abc123",
    "total_clicks": 150,
    "unique_visitors": 120,
    "clicks_by_day": [...]
}
```

## Implementation

### URL Shortener Service

```python
import hashlib
import base64
import redis
import mysql.connector
from datetime import datetime, timedelta
from flask import Flask, request, jsonify, redirect
import uuid

class URLShortener:
    def __init__(self):
        self.redis_client = redis.Redis(host='localhost', port=6379, db=0)
        self.db_connection = mysql.connector.connect(
            host='localhost',
            user='user',
            password='password',
            database='url_shortener'
        )
        self.base_url = "https://short.ly/"
        
    def generate_short_code(self, url, custom_code=None):
        if custom_code:
            return custom_code
            
        # Generate unique code using MD5 hash + counter
        url_hash = hashlib.md5(url.encode()).hexdigest()
        counter = self.get_next_counter()
        short_code = base64.urlsafe_b64encode(
            (url_hash + str(counter)).encode()
        ).decode()[:6]
        
        return short_code
    
    def get_next_counter(self):
        # Atomic counter using Redis
        return self.redis_client.incr('url_counter')
    
    def shorten_url(self, original_url, custom_code=None, expires_in=None):
        # Check if URL already exists
        existing = self.get_existing_url(original_url)
        if existing:
            return existing
            
        short_code = self.generate_short_code(original_url, custom_code)
        
        # Check if short code already exists
        if self.short_code_exists(short_code):
            if custom_code:
                raise ValueError("Custom code already exists")
            # Retry with different counter
            return self.shorten_url(original_url, custom_code, expires_in)
        
        expires_at = None
        if expires_in:
            expires_at = datetime.now() + timedelta(seconds=expires_in)
        
        # Store in database
        cursor = self.db_connection.cursor()
        query = """
        INSERT INTO urls (short_code, original_url, expires_at)
        VALUES (%s, %s, %s)
        """
        cursor.execute(query, (short_code, original_url, expires_at))
        self.db_connection.commit()
        
        # Cache the mapping
        self.redis_client.setex(
            f"url:{short_code}",
            3600,  # 1 hour cache
            original_url
        )
        
        return {
            "short_url": f"{self.base_url}{short_code}",
            "original_url": original_url,
            "expires_at": expires_at.isoformat() if expires_at else None
        }
    
    def get_original_url(self, short_code):
        # Check cache first
        cached_url = self.redis_client.get(f"url:{short_code}")
        if cached_url:
            return cached_url.decode()
        
        # Check database
        cursor = self.db_connection.cursor()
        query = """
        SELECT original_url, expires_at FROM urls 
        WHERE short_code = %s
        """
        cursor.execute(query, (short_code,))
        result = cursor.fetchone()
        
        if not result:
            return None
            
        original_url, expires_at = result
        
        # Check if expired
        if expires_at and datetime.now() > expires_at:
            return None
        
        # Cache for future requests
        self.redis_client.setex(f"url:{short_code}", 3600, original_url)
        
        return original_url
    
    def track_click(self, short_code, ip_address, user_agent, referer):
        cursor = self.db_connection.cursor()
        
        # Update click count
        update_query = "UPDATE urls SET click_count = click_count + 1 WHERE short_code = %s"
        cursor.execute(update_query, (short_code,))
        
        # Log analytics
        analytics_query = """
        INSERT INTO url_analytics (short_code, ip_address, user_agent, referer)
        VALUES (%s, %s, %s, %s)
        """
        cursor.execute(analytics_query, (short_code, ip_address, user_agent, referer))
        
        self.db_connection.commit()
    
    def get_analytics(self, short_code):
        cursor = self.db_connection.cursor()
        
        # Get basic stats
        stats_query = """
        SELECT click_count, created_at FROM urls WHERE short_code = %s
        """
        cursor.execute(stats_query, (short_code,))
        result = cursor.fetchone()
        
        if not result:
            return None
            
        click_count, created_at = result
        
        # Get daily clicks
        daily_query = """
        SELECT DATE(clicked_at) as date, COUNT(*) as clicks
        FROM url_analytics 
        WHERE short_code = %s 
        GROUP BY DATE(clicked_at)
        ORDER BY date DESC
        LIMIT 30
        """
        cursor.execute(daily_query, (short_code,))
        daily_clicks = cursor.fetchall()
        
        return {
            "short_code": short_code,
            "total_clicks": click_count,
            "created_at": created_at.isoformat(),
            "daily_clicks": [{"date": str(row[0]), "clicks": row[1]} for row in daily_clicks]
        }

# Flask API
app = Flask(__name__)
url_shortener = URLShortener()

@app.route('/api/v1/shorten', methods=['POST'])
def shorten_url():
    data = request.get_json()
    original_url = data.get('url')
    custom_code = data.get('custom_code')
    expires_in = data.get('expires_in')
    
    if not original_url:
        return jsonify({"error": "URL is required"}), 400
    
    try:
        result = url_shortener.shorten_url(original_url, custom_code, expires_in)
        return jsonify(result), 201
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

@app.route('/<short_code>')
def redirect_url(short_code):
    original_url = url_shortener.get_original_url(short_code)
    
    if not original_url:
        return jsonify({"error": "URL not found"}), 404
    
    # Track click
    url_shortener.track_click(
        short_code,
        request.remote_addr,
        request.headers.get('User-Agent'),
        request.headers.get('Referer')
    )
    
    return redirect(original_url, code=302)

@app.route('/api/v1/analytics/<short_code>')
def get_analytics(short_code):
    analytics = url_shortener.get_analytics(short_code)
    
    if not analytics:
        return jsonify({"error": "Analytics not found"}), 404
    
    return jsonify(analytics)

if __name__ == '__main__':
    app.run(debug=True)
```

## Scalability Considerations

### Database Scaling
- **Read Replicas**: Use read replicas for analytics queries
- **Sharding**: Shard by short_code hash for write scaling
- **Partitioning**: Partition analytics table by date

### Caching Strategy
- **Redis Cluster**: Use Redis cluster for high availability
- **CDN**: Cache redirects at CDN level
- **Browser Caching**: Set appropriate cache headers

### Performance Optimizations
- **Connection Pooling**: Use database connection pools
- **Async Processing**: Process analytics asynchronously
- **Batch Operations**: Batch database writes

### Monitoring
- **Metrics**: Track QPS, latency, error rates
- **Alerts**: Set up alerts for high error rates
- **Logging**: Comprehensive logging for debugging

## Capacity Planning

### Assumptions
- 100M URLs stored
- 100:1 read/write ratio
- 1000 writes/second
- 100,000 reads/second

### Storage
- URL table: ~100M * 200 bytes = 20GB
- Analytics table: ~10B records * 100 bytes = 1TB
- Total: ~1TB (with indexes and overhead)

### Bandwidth
- Write: 1000 * 1KB = 1MB/s
- Read: 100,000 * 0.5KB = 50MB/s
- Total: ~51MB/s

### Servers
- Web servers: 10-20 instances
- Database: 1 master + 3 read replicas
- Cache: 3 Redis instances
