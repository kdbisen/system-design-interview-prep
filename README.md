# System Design Interview Preparation

A comprehensive collection of **18 different system design problems** with high-level and low-level designs, plus complete Java implementations.

## Table of Contents

### Core Systems (10)
1. [URL Shortener (TinyURL)](#1-url-shortener-tinyurl) ✅
2. [Chat/Messaging System](#2-chatmessaging-system) ✅
3. [Social Media Feed System](#3-social-media-feed-system) ✅
4. [Video Streaming Platform](#4-video-streaming-platform) ✅
5. [E-commerce Platform](#5-e-commerce-platform) ✅
6. [Search Engine](#6-search-engine) ✅
7. [Distributed Cache System](#7-distributed-cache-system) ✅
8. [File Storage System](#8-file-storage-system) ✅
9. [Real-time Analytics System](#9-real-time-analytics-system) ✅
10. [Notification System](#10-notification-system) ✅

### Bonus Advanced Systems (8)
11. [Rate Limiting System](#11-rate-limiting-system) ✅
12. [Distributed Lock System](#12-distributed-lock-system) ✅
13. [API Gateway System](#13-api-gateway-system) ✅
14. [Distributed Logging System](#14-distributed-logging-system) ✅
15. [Distributed Task Scheduler](#15-distributed-task-scheduler) ✅
16. [Event Sourcing System](#16-event-sourcing-system) ✅
17. [Distributed Configuration System](#17-distributed-configuration-system) ✅
18. [Circuit Breaker System](#18-circuit-breaker-system) ✅

## How to Use This Repository

Each system design includes:
- **Problem Statement**: Clear description of what we're building
- **Requirements**: Functional and non-functional requirements
- **High-Level Design**: System architecture overview with diagrams
- **Low-Level Design**: Detailed component design and data flow
- **Database Schema**: Complete SQL schemas with indexes and relationships
- **API Design**: RESTful endpoints with request/response examples
- **Java Implementation**: Complete working Spring Boot applications
- **Scalability Considerations**: How to handle growth and performance
- **Capacity Planning**: Storage, bandwidth, and server requirements

## Prerequisites

- Java 17+ and Spring Boot knowledge
- Basic understanding of distributed systems
- Knowledge of databases (SQL and NoSQL)
- Understanding of caching strategies (Redis, Memcached)
- Familiarity with microservices architecture
- Basic knowledge of message queues (RabbitMQ, Kafka)
- Understanding of load balancing and CDN concepts

## Getting Started

1. Clone this repository
2. Navigate to any system design folder (e.g., `01-url-shortener/`)
3. Read the comprehensive design document (`README.md`)
4. Review the complete Java implementation
5. Set up the required dependencies (PostgreSQL, Redis, etc.)
6. Run the Spring Boot application
7. Test the APIs using the provided examples
8. Practice explaining the design in your own words

## Quick Start Example

```bash
# Navigate to URL Shortener example
cd 01-url-shortener/

# Set up database (PostgreSQL)
createdb url_shortener
psql url_shortener < database_schema.sql

# Install dependencies
pip install -r requirements.txt

# Run the application
python url_shortener.py

# Test the API
curl -X POST http://localhost:5000/api/v1/shorten \
  -H "Content-Type: application/json" \
  -d '{"url": "https://example.com/very/long/url"}'
```

## Interview Tips

1. **Start with Requirements**: Always clarify functional and non-functional requirements
2. **Estimate Scale**: Calculate QPS, storage, bandwidth requirements
3. **Draw Diagrams**: Use visual representations to explain your design
4. **Think About Bottlenecks**: Identify potential issues and solutions
5. **Consider Trade-offs**: Every design decision has pros and cons
6. **Be Ready to Deep Dive**: Interviewers may ask about specific components

## Common System Design Patterns

- **Load Balancing**: Distribute traffic across multiple servers
- **Caching**: Store frequently accessed data in memory
- **Database Sharding**: Split data across multiple databases
- **CDN**: Distribute content globally for better performance
- **Message Queues**: Decouple services for better scalability
- **Microservices**: Break monolith into smaller, independent services

Happy practicing! 🚀
