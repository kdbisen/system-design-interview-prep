import hashlib
import base64
import redis
import mysql.connector
from datetime import datetime, timedelta
from flask import Flask, request, jsonify, redirect
import uuid
import json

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
    
    def get_existing_url(self, original_url):
        """Check if URL already exists and return existing short URL"""
        cursor = self.db_connection.cursor()
        query = "SELECT short_code FROM urls WHERE original_url = %s LIMIT 1"
        cursor.execute(query, (original_url,))
        result = cursor.fetchone()
        
        if result:
            short_code = result[0]
            return {
                "short_url": f"{self.base_url}{short_code}",
                "original_url": original_url,
                "existing": True
            }
        return None
    
    def short_code_exists(self, short_code):
        """Check if short code already exists"""
        cursor = self.db_connection.cursor()
        query = "SELECT 1 FROM urls WHERE short_code = %s LIMIT 1"
        cursor.execute(query, (short_code,))
        return cursor.fetchone() is not None
    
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

@app.route('/health')
def health_check():
    return jsonify({"status": "healthy"})

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
