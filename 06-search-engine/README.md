# 6. Search Engine (Google)

## Problem Statement

Design a web search engine like Google that supports:
- Web crawling and indexing
- Full-text search across billions of web pages
- Ranking algorithms (PageRank)
- Real-time search results
- Image and video search

## Requirements

### Functional Requirements
- Crawl and index web pages
- Full-text search with ranking
- Handle complex queries
- Support different content types (text, images, videos)
- Auto-complete and suggestions
- Search analytics and logging

### Non-Functional Requirements
- Sub-second search response time
- Handle 10B+ web pages
- Support 100K queries per second
- High availability (99.9%)
- Scalable architecture

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Web       │    │   Mobile    │    │   API       │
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
                    │  Query      │
                    │  Processor  │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Web         │  │  Indexer     │  │  Ranker     │
│  Crawler     │  │  Service     │  │  Service    │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  URL         │  │  Document       │  │  Inverted   │
│  Database    │  │  Database       │  │  Index       │
│  (PostgreSQL)│  │  (MongoDB)      │  │  (Elasticsearch)│
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **Web Crawler**: Discover and fetch web pages
2. **Indexer**: Parse and index content
3. **Query Processor**: Handle search queries
4. **Ranker**: Rank search results
5. **URL Frontier**: Manage crawling queue
6. **Document Store**: Store web page content

### Database Schema

```sql
-- URLs table (URL frontier)
CREATE TABLE urls (
    id UUID PRIMARY KEY,
    url VARCHAR(2048) UNIQUE NOT NULL,
    domain VARCHAR(255) NOT NULL,
    status VARCHAR(20) DEFAULT 'pending', -- 'pending', 'crawling', 'crawled', 'failed'
    priority INT DEFAULT 0,
    last_crawled TIMESTAMP,
    next_crawl TIMESTAMP,
    crawl_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_domain (domain),
    INDEX idx_status (status),
    INDEX idx_priority (priority),
    INDEX idx_next_crawl (next_crawl)
);

-- Web pages table
CREATE TABLE web_pages (
    id UUID PRIMARY KEY,
    url_id UUID NOT NULL REFERENCES urls(id),
    title VARCHAR(500),
    content TEXT,
    content_hash VARCHAR(64) UNIQUE,
    content_type VARCHAR(100),
    content_length INT,
    language VARCHAR(10),
    meta_description TEXT,
    meta_keywords TEXT,
    links JSON, -- outgoing links
    images JSON, -- image URLs and alt text
    crawled_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_url_id (url_id),
    INDEX idx_content_hash (content_hash),
    INDEX idx_crawled_at (crawled_at),
    FULLTEXT(title, content, meta_description)
);

-- Inverted index (simplified representation)
CREATE TABLE inverted_index (
    term VARCHAR(255) NOT NULL,
    document_id UUID NOT NULL,
    term_frequency INT NOT NULL,
    position JSON, -- positions where term appears
    PRIMARY KEY (term, document_id),
    INDEX idx_term (term),
    INDEX idx_document_id (document_id)
);

-- Page ranks
CREATE TABLE page_ranks (
    document_id UUID PRIMARY KEY REFERENCES web_pages(id),
    rank_score DECIMAL(10,8) NOT NULL,
    inbound_links INT DEFAULT 0,
    outbound_links INT DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_rank_score (rank_score DESC)
);

-- Search queries log
CREATE TABLE search_queries (
    id UUID PRIMARY KEY,
    query_text VARCHAR(500) NOT NULL,
    user_id VARCHAR(100),
    ip_address VARCHAR(45),
    results_count INT,
    response_time_ms INT,
    clicked_result_id UUID,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_query_text (query_text),
    INDEX idx_created_at (created_at),
    INDEX idx_user_id (user_id)
);

-- Domains table
CREATE TABLE domains (
    id UUID PRIMARY KEY,
    domain VARCHAR(255) UNIQUE NOT NULL,
    robots_txt TEXT,
    crawl_delay INT DEFAULT 1,
    last_robots_check TIMESTAMP,
    is_allowed BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_domain (domain)
);
```

### API Design

```http
# Search query
GET /api/v1/search?q=java programming&limit=10&offset=0&type=web
Response:
{
    "query": "java programming",
    "total_results": 1250000,
    "results": [
        {
            "id": "doc-123",
            "title": "Java Programming Tutorial",
            "url": "https://example.com/java-tutorial",
            "snippet": "Learn Java programming with our comprehensive tutorial...",
            "rank_score": 0.95,
            "domain": "example.com",
            "crawled_at": "2024-01-01T12:00:00Z"
        }
    ],
    "suggestions": [
        "java programming tutorial",
        "java programming language",
        "java programming course"
    ],
    "search_time_ms": 45
}

# Auto-complete
GET /api/v1/suggestions?q=java prog&limit=5
Response:
{
    "suggestions": [
        "java programming",
        "java programming tutorial",
        "java programming language",
        "java programming course",
        "java programming jobs"
    ]
}

# Image search
GET /api/v1/search/images?q=mountain landscape&limit=20&offset=0
Response:
{
    "query": "mountain landscape",
    "total_results": 50000,
    "results": [
        {
            "id": "img-123",
            "title": "Beautiful Mountain Landscape",
            "url": "https://example.com/mountain.jpg",
            "thumbnail_url": "https://example.com/mountain_thumb.jpg",
            "source_url": "https://example.com/page",
            "width": 1920,
            "height": 1080,
            "file_size": 245760
        }
    ]
}
```

## Implementation

### Search Engine Service

```java
package com.search.engine;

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
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableAsync;

import javax.persistence.*;
import java.io.Serializable;
import java.util.*;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.math.BigDecimal;
import java.net.URL;
import java.net.HttpURLConnection;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.regex.Pattern;
import java.util.regex.Matcher;

// Entity Classes
@Entity
@Table(name = "urls")
@EntityListeners(AuditingEntityListener.class)
public class Url {
    @Id
    private String id;
    
    @Column(unique = true, nullable = false, length = 2048)
    private String url;
    
    private String domain;
    private String status = "pending";
    private int priority = 0;
    private LocalDateTime lastCrawled;
    private LocalDateTime nextCrawl;
    private int crawlCount = 0;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Url() {}
    
    public Url(String id, String url, String domain) {
        this.id = id;
        this.url = url;
        this.domain = domain;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
    
    public String getDomain() { return domain; }
    public void setDomain(String domain) { this.domain = domain; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public int getPriority() { return priority; }
    public void setPriority(int priority) { this.priority = priority; }
    
    public LocalDateTime getLastCrawled() { return lastCrawled; }
    public void setLastCrawled(LocalDateTime lastCrawled) { this.lastCrawled = lastCrawled; }
    
    public LocalDateTime getNextCrawl() { return nextCrawl; }
    public void setNextCrawl(LocalDateTime nextCrawl) { this.nextCrawl = nextCrawl; }
    
    public int getCrawlCount() { return crawlCount; }
    public void setCrawlCount(int crawlCount) { this.crawlCount = crawlCount; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "web_pages")
@EntityListeners(AuditingEntityListener.class)
public class WebPage {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "url_id", nullable = false)
    private Url url;
    
    private String title;
    
    @Column(columnDefinition = "TEXT")
    private String content;
    
    @Column(unique = true)
    private String contentHash;
    
    private String contentType;
    private int contentLength;
    private String language;
    private String metaDescription;
    private String metaKeywords;
    private String links; // JSON string
    private String images; // JSON string
    
    @CreatedDate
    private LocalDateTime crawledAt;
    
    // Constructors, getters, setters
    public WebPage() {}
    
    public WebPage(String id, Url url, String title, String content) {
        this.id = id;
        this.url = url;
        this.title = title;
        this.content = content;
        this.contentHash = generateContentHash(content);
    }
    
    private String generateContentHash(String content) {
        return String.valueOf(content.hashCode());
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Url getUrl() { return url; }
    public void setUrl(Url url) { this.url = url; }
    
    public String getTitle() { return title; }
    public void setTitle(String title) { this.title = title; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getContentHash() { return contentHash; }
    public void setContentHash(String contentHash) { this.contentHash = contentHash; }
    
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    
    public int getContentLength() { return contentLength; }
    public void setContentLength(int contentLength) { this.contentLength = contentLength; }
    
    public String getLanguage() { return language; }
    public void setLanguage(String language) { this.language = language; }
    
    public String getMetaDescription() { return metaDescription; }
    public void setMetaDescription(String metaDescription) { this.metaDescription = metaDescription; }
    
    public String getMetaKeywords() { return metaKeywords; }
    public void setMetaKeywords(String metaKeywords) { this.metaKeywords = metaKeywords; }
    
    public String getLinks() { return links; }
    public void setLinks(String links) { this.links = links; }
    
    public String getImages() { return images; }
    public void setImages(String images) { this.images = images; }
    
    public LocalDateTime getCrawledAt() { return crawledAt; }
    public void setCrawledAt(LocalDateTime crawledAt) { this.crawledAt = crawledAt; }
}

@Entity
@Table(name = "inverted_index")
public class InvertedIndex {
    @EmbeddedId
    private InvertedIndexId id;
    
    private int termFrequency;
    private String position; // JSON string
    
    // Constructors, getters, setters
    public InvertedIndex() {}
    
    public InvertedIndex(String term, String documentId, int termFrequency) {
        this.id = new InvertedIndexId(term, documentId);
        this.termFrequency = termFrequency;
    }
    
    // Getters and setters
    public InvertedIndexId getId() { return id; }
    public void setId(InvertedIndexId id) { this.id = id; }
    
    public int getTermFrequency() { return termFrequency; }
    public void setTermFrequency(int termFrequency) { this.termFrequency = termFrequency; }
    
    public String getPosition() { return position; }
    public void setPosition(String position) { this.position = position; }
}

@Embeddable
public class InvertedIndexId implements Serializable {
    private String term;
    private String documentId;
    
    public InvertedIndexId() {}
    
    public InvertedIndexId(String term, String documentId) {
        this.term = term;
        this.documentId = documentId;
    }
    
    // Getters and setters
    public String getTerm() { return term; }
    public void setTerm(String term) { this.term = term; }
    
    public String getDocumentId() { return documentId; }
    public void setDocumentId(String documentId) { this.documentId = documentId; }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        InvertedIndexId that = (InvertedIndexId) o;
        return Objects.equals(term, that.term) &&
               Objects.equals(documentId, that.documentId);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(term, documentId);
    }
}

@Entity
@Table(name = "page_ranks")
@EntityListeners(AuditingEntityListener.class)
public class PageRank {
    @Id
    private String documentId;
    
    private BigDecimal rankScore;
    private int inboundLinks = 0;
    private int outboundLinks = 0;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public PageRank() {}
    
    public PageRank(String documentId, BigDecimal rankScore) {
        this.documentId = documentId;
        this.rankScore = rankScore;
    }
    
    // Getters and setters
    public String getDocumentId() { return documentId; }
    public void setDocumentId(String documentId) { this.documentId = documentId; }
    
    public BigDecimal getRankScore() { return rankScore; }
    public void setRankScore(BigDecimal rankScore) { this.rankScore = rankScore; }
    
    public int getInboundLinks() { return inboundLinks; }
    public void setInboundLinks(int inboundLinks) { this.inboundLinks = inboundLinks; }
    
    public int getOutboundLinks() { return outboundLinks; }
    public void setOutboundLinks(int outboundLinks) { this.outboundLinks = outboundLinks; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "search_queries")
@EntityListeners(AuditingEntityListener.class)
public class SearchQuery {
    @Id
    private String id;
    
    private String queryText;
    private String userId;
    private String ipAddress;
    private int resultsCount;
    private int responseTimeMs;
    private String clickedResultId;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public SearchQuery() {}
    
    public SearchQuery(String id, String queryText) {
        this.id = id;
        this.queryText = queryText;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getQueryText() { return queryText; }
    public void setQueryText(String queryText) { this.queryText = queryText; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }
    
    public int getResultsCount() { return resultsCount; }
    public void setResultsCount(int resultsCount) { this.resultsCount = resultsCount; }
    
    public int getResponseTimeMs() { return responseTimeMs; }
    public void setResponseTimeMs(int responseTimeMs) { this.responseTimeMs = responseTimeMs; }
    
    public String getClickedResultId() { return clickedResultId; }
    public void setClickedResultId(String clickedResultId) { this.clickedResultId = clickedResultId; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

// Repository Interfaces
@Repository
public interface UrlRepository extends JpaRepository<Url, String> {
    List<Url> findByStatusOrderByPriorityDesc(String status, Pageable pageable);
    List<Url> findByDomainAndStatus(String domain, String status);
    
    @Query("SELECT u FROM Url u WHERE u.nextCrawl <= :now AND u.status = 'pending' ORDER BY u.priority DESC")
    List<Url> findUrlsToCrawl(@Param("now") LocalDateTime now, Pageable pageable);
}

@Repository
public interface WebPageRepository extends JpaRepository<WebPage, String> {
    Optional<WebPage> findByContentHash(String contentHash);
    List<WebPage> findByUrlDomain(String domain, Pageable pageable);
    
    @Query("SELECT wp FROM WebPage wp WHERE wp.content LIKE %:query% OR wp.title LIKE %:query%")
    List<WebPage> searchByContent(@Param("query") String query, Pageable pageable);
}

@Repository
public interface InvertedIndexRepository extends JpaRepository<InvertedIndex, InvertedIndexId> {
    List<InvertedIndex> findByTerm(String term);
    List<InvertedIndex> findByTermIn(List<String> terms);
}

@Repository
public interface PageRankRepository extends JpaRepository<PageRank, String> {
    List<PageRank> findByRankScoreGreaterThanOrderByRankScoreDesc(BigDecimal minScore, Pageable pageable);
}

@Repository
public interface SearchQueryRepository extends JpaRepository<SearchQuery, String> {
    List<SearchQuery> findByQueryTextContaining(String queryText, Pageable pageable);
    
    @Query("SELECT sq.queryText, COUNT(sq) FROM SearchQuery sq GROUP BY sq.queryText ORDER BY COUNT(sq) DESC")
    List<Object[]> findPopularQueries(Pageable pageable);
}

// Service Classes
@Service
public class WebCrawlerService {
    
    @Autowired
    private UrlRepository urlRepository;
    
    @Autowired
    private WebPageRepository webPageRepository;
    
    @Autowired
    private InvertedIndexRepository invertedIndexRepository;
    
    @Autowired
    private PageRankRepository pageRankRepository;
    
    @Async
    public void crawlUrl(String urlId) {
        Url url = urlRepository.findById(urlId)
            .orElseThrow(() -> new RuntimeException("URL not found"));
        
        try {
            url.setStatus("crawling");
            urlRepository.save(url);
            
            // Fetch web page content
            String content = fetchWebPageContent(url.getUrl());
            if (content == null || content.isEmpty()) {
                url.setStatus("failed");
                urlRepository.save(url);
                return;
            }
            
            // Parse content
            WebPageContent parsedContent = parseWebPageContent(content, url.getUrl());
            
            // Check if content already exists
            Optional<WebPage> existingPage = webPageRepository.findByContentHash(parsedContent.getContentHash());
            if (existingPage.isPresent()) {
                url.setStatus("crawled");
                url.setLastCrawled(LocalDateTime.now());
                urlRepository.save(url);
                return;
            }
            
            // Save web page
            WebPage webPage = new WebPage();
            webPage.setId(UUID.randomUUID().toString());
            webPage.setUrl(url);
            webPage.setTitle(parsedContent.getTitle());
            webPage.setContent(parsedContent.getContent());
            webPage.setContentHash(parsedContent.getContentHash());
            webPage.setContentType(parsedContent.getContentType());
            webPage.setContentLength(parsedContent.getContent().length());
            webPage.setMetaDescription(parsedContent.getMetaDescription());
            webPage.setMetaKeywords(parsedContent.getMetaKeywords());
            webPage.setLinks(parsedContent.getLinks());
            webPage.setImages(parsedContent.getImages());
            
            WebPage savedPage = webPageRepository.save(webPage);
            
            // Build inverted index
            buildInvertedIndex(savedPage);
            
            // Extract and add new URLs
            extractAndAddUrls(parsedContent.getLinks(), url.getDomain());
            
            // Update URL status
            url.setStatus("crawled");
            url.setLastCrawled(LocalDateTime.now());
            url.setCrawlCount(url.getCrawlCount() + 1);
            url.setNextCrawl(LocalDateTime.now().plusDays(1)); // Re-crawl in 1 day
            urlRepository.save(url);
            
        } catch (Exception e) {
            url.setStatus("failed");
            urlRepository.save(url);
        }
    }
    
    private String fetchWebPageContent(String urlString) {
        try {
            URL url = new URL(urlString);
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("GET");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(10000);
            connection.setRequestProperty("User-Agent", "SearchEngineBot/1.0");
            
            BufferedReader reader = new BufferedReader(new InputStreamReader(connection.getInputStream()));
            StringBuilder content = new StringBuilder();
            String line;
            
            while ((line = reader.readLine()) != null) {
                content.append(line).append("\n");
            }
            
            reader.close();
            return content.toString();
            
        } catch (Exception e) {
            return null;
        }
    }
    
    private WebPageContent parseWebPageContent(String content, String url) {
        WebPageContent parsed = new WebPageContent();
        
        // Extract title
        Pattern titlePattern = Pattern.compile("<title>(.*?)</title>", Pattern.CASE_INSENSITIVE);
        Matcher titleMatcher = titlePattern.matcher(content);
        if (titleMatcher.find()) {
            parsed.setTitle(titleMatcher.group(1).trim());
        }
        
        // Extract meta description
        Pattern descPattern = Pattern.compile("<meta name=\"description\" content=\"(.*?)\"", Pattern.CASE_INSENSITIVE);
        Matcher descMatcher = descPattern.matcher(content);
        if (descMatcher.find()) {
            parsed.setMetaDescription(descMatcher.group(1).trim());
        }
        
        // Extract meta keywords
        Pattern keywordsPattern = Pattern.compile("<meta name=\"keywords\" content=\"(.*?)\"", Pattern.CASE_INSENSITIVE);
        Matcher keywordsMatcher = keywordsPattern.matcher(content);
        if (keywordsMatcher.find()) {
            parsed.setMetaKeywords(keywordsMatcher.group(1).trim());
        }
        
        // Remove HTML tags and extract text content
        String textContent = content.replaceAll("<[^>]+>", " ")
            .replaceAll("\\s+", " ")
            .trim();
        parsed.setContent(textContent);
        
        // Extract links
        Pattern linkPattern = Pattern.compile("<a[^>]+href=\"([^\"]+)\"", Pattern.CASE_INSENSITIVE);
        Matcher linkMatcher = linkPattern.matcher(content);
        List<String> links = new ArrayList<>();
        while (linkMatcher.find()) {
            String link = linkMatcher.group(1);
            if (link.startsWith("http")) {
                links.add(link);
            }
        }
        parsed.setLinks(String.join(",", links));
        
        // Extract images
        Pattern imgPattern = Pattern.compile("<img[^>]+src=\"([^\"]+)\"", Pattern.CASE_INSENSITIVE);
        Matcher imgMatcher = imgPattern.matcher(content);
        List<String> images = new ArrayList<>();
        while (imgMatcher.find()) {
            images.add(imgMatcher.group(1));
        }
        parsed.setImages(String.join(",", images));
        
        parsed.setContentHash(String.valueOf(textContent.hashCode()));
        parsed.setContentType("text/html");
        
        return parsed;
    }
    
    private void buildInvertedIndex(WebPage webPage) {
        String content = webPage.getTitle() + " " + webPage.getContent();
        String[] words = content.toLowerCase().split("\\W+");
        
        Map<String, Integer> termFrequencies = new HashMap<>();
        Map<String, List<Integer>> termPositions = new HashMap<>();
        
        for (int i = 0; i < words.length; i++) {
            String word = words[i].trim();
            if (word.length() > 2) { // Ignore short words
                termFrequencies.put(word, termFrequencies.getOrDefault(word, 0) + 1);
                termPositions.computeIfAbsent(word, k -> new ArrayList<>()).add(i);
            }
        }
        
        for (Map.Entry<String, Integer> entry : termFrequencies.entrySet()) {
            String term = entry.getKey();
            int frequency = entry.getValue();
            List<Integer> positions = termPositions.get(term);
            
            InvertedIndex index = new InvertedIndex();
            index.setId(new InvertedIndexId(term, webPage.getId()));
            index.setTermFrequency(frequency);
            index.setPosition(positions.toString());
            
            invertedIndexRepository.save(index);
        }
    }
    
    private void extractAndAddUrls(List<String> links, String currentDomain) {
        for (String link : links) {
            try {
                URL url = new URL(link);
                String domain = url.getHost();
                
                // Check if URL already exists
                Optional<Url> existingUrl = urlRepository.findByUrl(link);
                if (existingUrl.isEmpty()) {
                    Url newUrl = new Url();
                    newUrl.setId(UUID.randomUUID().toString());
                    newUrl.setUrl(link);
                    newUrl.setDomain(domain);
                    newUrl.setPriority(domain.equals(currentDomain) ? 10 : 5); // Higher priority for same domain
                    urlRepository.save(newUrl);
                }
            } catch (Exception e) {
                // Skip invalid URLs
            }
        }
    }
    
    public List<Url> getUrlsToCrawl(int limit) {
        Pageable pageable = PageRequest.of(0, limit);
        return urlRepository.findUrlsToCrawl(LocalDateTime.now(), pageable);
    }
}

@Service
public class SearchService {
    
    @Autowired
    private WebPageRepository webPageRepository;
    
    @Autowired
    private InvertedIndexRepository invertedIndexRepository;
    
    @Autowired
    private PageRankRepository pageRankRepository;
    
    @Autowired
    private SearchQueryRepository searchQueryRepository;
    
    public SearchResult search(String query, int limit, int offset) {
        long startTime = System.currentTimeMillis();
        
        // Log search query
        SearchQuery searchQuery = new SearchQuery();
        searchQuery.setId(UUID.randomUUID().toString());
        searchQuery.setQueryText(query);
        searchQuery.setCreatedAt(LocalDateTime.now());
        
        // Tokenize query
        String[] queryTerms = query.toLowerCase().split("\\W+");
        List<String> validTerms = Arrays.stream(queryTerms)
            .filter(term -> term.length() > 2)
            .collect(Collectors.toList());
        
        if (validTerms.isEmpty()) {
            return new SearchResult(query, 0, new ArrayList<>(), new ArrayList<>(), 0);
        }
        
        // Find documents containing query terms
        List<InvertedIndex> indexes = invertedIndexRepository.findByTermIn(validTerms);
        
        // Group by document ID and calculate relevance scores
        Map<String, DocumentScore> documentScores = new HashMap<>();
        
        for (InvertedIndex index : indexes) {
            String documentId = index.getId().getDocumentId();
            String term = index.getId().getTerm();
            
            DocumentScore score = documentScores.computeIfAbsent(documentId, k -> new DocumentScore(documentId));
            score.addTermScore(term, index.getTermFrequency());
        }
        
        // Get PageRank scores
        for (DocumentScore score : documentScores.values()) {
            Optional<PageRank> pageRank = pageRankRepository.findById(score.getDocumentId());
            if (pageRank.isPresent()) {
                score.setPageRankScore(pageRank.get().getRankScore());
            }
        }
        
        // Sort by combined score
        List<DocumentScore> sortedScores = documentScores.values().stream()
            .sorted((s1, s2) -> Double.compare(s2.getCombinedScore(), s1.getCombinedScore()))
            .collect(Collectors.toList());
        
        // Get web pages for top results
        List<String> topDocumentIds = sortedScores.stream()
            .skip(offset)
            .limit(limit)
            .map(DocumentScore::getDocumentId)
            .collect(Collectors.toList());
        
        List<WebPage> results = new ArrayList<>();
        for (String documentId : topDocumentIds) {
            webPageRepository.findById(documentId).ifPresent(results::add);
        }
        
        // Generate snippets
        List<SearchSnippet> snippets = generateSnippets(results, validTerms);
        
        // Get suggestions
        List<String> suggestions = getSuggestions(query);
        
        long responseTime = System.currentTimeMillis() - startTime;
        
        // Update search query with results
        searchQuery.setResultsCount(results.size());
        searchQuery.setResponseTimeMs((int) responseTime);
        searchQueryRepository.save(searchQuery);
        
        return new SearchResult(query, documentScores.size(), snippets, suggestions, responseTime);
    }
    
    private List<SearchSnippet> generateSnippets(List<WebPage> pages, List<String> queryTerms) {
        List<SearchSnippet> snippets = new ArrayList<>();
        
        for (WebPage page : pages) {
            String content = page.getContent();
            String snippet = generateSnippet(content, queryTerms);
            
            SearchSnippet searchSnippet = new SearchSnippet();
            searchSnippet.setId(page.getId());
            searchSnippet.setTitle(page.getTitle());
            searchSnippet.setUrl(page.getUrl().getUrl());
            searchSnippet.setSnippet(snippet);
            searchSnippet.setDomain(page.getUrl().getDomain());
            searchSnippet.setCrawledAt(page.getCrawledAt());
            
            snippets.add(searchSnippet);
        }
        
        return snippets;
    }
    
    private String generateSnippet(String content, List<String> queryTerms) {
        if (content.length() <= 200) {
            return content;
        }
        
        // Find the best position to start the snippet
        int bestPosition = 0;
        int maxMatches = 0;
        
        for (int i = 0; i <= content.length() - 200; i += 50) {
            String window = content.substring(i, Math.min(i + 200, content.length())).toLowerCase();
            int matches = 0;
            
            for (String term : queryTerms) {
                if (window.contains(term)) {
                    matches++;
                }
            }
            
            if (matches > maxMatches) {
                maxMatches = matches;
                bestPosition = i;
            }
        }
        
        String snippet = content.substring(bestPosition, Math.min(bestPosition + 200, content.length()));
        if (bestPosition > 0) {
            snippet = "..." + snippet;
        }
        if (bestPosition + 200 < content.length()) {
            snippet = snippet + "...";
        }
        
        return snippet;
    }
    
    private List<String> getSuggestions(String query) {
        Pageable pageable = PageRequest.of(0, 5);
        List<SearchQuery> similarQueries = searchQueryRepository.findByQueryTextContaining(query, pageable);
        
        return similarQueries.stream()
            .map(SearchQuery::getQueryText)
            .distinct()
            .limit(5)
            .collect(Collectors.toList());
    }
}

// Helper Classes
class WebPageContent {
    private String title;
    private String content;
    private String contentHash;
    private String contentType;
    private String metaDescription;
    private String metaKeywords;
    private String links;
    private String images;
    
    // Getters and setters
    public String getTitle() { return title; }
    public void setTitle(String title) { this.title = title; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getContentHash() { return contentHash; }
    public void setContentHash(String contentHash) { this.contentHash = contentHash; }
    
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    
    public String getMetaDescription() { return metaDescription; }
    public void setMetaDescription(String metaDescription) { this.metaDescription = metaDescription; }
    
    public String getMetaKeywords() { return metaKeywords; }
    public void setMetaKeywords(String metaKeywords) { this.metaKeywords = metaKeywords; }
    
    public String getLinks() { return links; }
    public void setLinks(String links) { this.links = links; }
    
    public String getImages() { return images; }
    public void setImages(String images) { this.images = images; }
}

class DocumentScore {
    private String documentId;
    private Map<String, Integer> termScores = new HashMap<>();
    private BigDecimal pageRankScore = BigDecimal.ZERO;
    
    public DocumentScore(String documentId) {
        this.documentId = documentId;
    }
    
    public void addTermScore(String term, int frequency) {
        termScores.put(term, termScores.getOrDefault(term, 0) + frequency);
    }
    
    public double getCombinedScore() {
        double tfScore = termScores.values().stream().mapToInt(Integer::intValue).sum();
        double pageRank = pageRankScore.doubleValue();
        return tfScore * 0.7 + pageRank * 0.3; // Weighted combination
    }
    
    // Getters and setters
    public String getDocumentId() { return documentId; }
    public void setDocumentId(String documentId) { this.documentId = documentId; }
    
    public Map<String, Integer> getTermScores() { return termScores; }
    public void setTermScores(Map<String, Integer> termScores) { this.termScores = termScores; }
    
    public BigDecimal getPageRankScore() { return pageRankScore; }
    public void setPageRankScore(BigDecimal pageRankScore) { this.pageRankScore = pageRankScore; }
}

class SearchSnippet {
    private String id;
    private String title;
    private String url;
    private String snippet;
    private String domain;
    private LocalDateTime crawledAt;
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getTitle() { return title; }
    public void setTitle(String title) { this.title = title; }
    
    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
    
    public String getSnippet() { return snippet; }
    public void setSnippet(String snippet) { this.snippet = snippet; }
    
    public String getDomain() { return domain; }
    public void setDomain(String domain) { this.domain = domain; }
    
    public LocalDateTime getCrawledAt() { return crawledAt; }
    public void setCrawledAt(LocalDateTime crawledAt) { this.crawledAt = crawledAt; }
}

class SearchResult {
    private String query;
    private long totalResults;
    private List<SearchSnippet> results;
    private List<String> suggestions;
    private long searchTimeMs;
    
    public SearchResult(String query, long totalResults, List<SearchSnippet> results, 
                       List<String> suggestions, long searchTimeMs) {
        this.query = query;
        this.totalResults = totalResults;
        this.results = results;
        this.suggestions = suggestions;
        this.searchTimeMs = searchTimeMs;
    }
    
    // Getters and setters
    public String getQuery() { return query; }
    public void setQuery(String query) { this.query = query; }
    
    public long getTotalResults() { return totalResults; }
    public void setTotalResults(long totalResults) { this.totalResults = totalResults; }
    
    public List<SearchSnippet> getResults() { return results; }
    public void setResults(List<SearchSnippet> results) { this.results = results; }
    
    public List<String> getSuggestions() { return suggestions; }
    public void setSuggestions(List<String> suggestions) { this.suggestions = suggestions; }
    
    public long getSearchTimeMs() { return searchTimeMs; }
    public void setSearchTimeMs(long searchTimeMs) { this.searchTimeMs = searchTimeMs; }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class SearchController {
    
    @Autowired
    private SearchService searchService;
    
    @Autowired
    private WebCrawlerService crawlerService;
    
    @GetMapping("/search")
    public SearchResult search(
            @RequestParam String q,
            @RequestParam(defaultValue = "10") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return searchService.search(q, limit, offset);
    }
    
    @GetMapping("/suggestions")
    public Map<String, List<String>> getSuggestions(@RequestParam String q) {
        // Implementation for auto-complete suggestions
        Map<String, List<String>> response = new HashMap<>();
        response.put("suggestions", Arrays.asList("java programming", "java tutorial", "java course"));
        return response;
    }
    
    @PostMapping("/crawl")
    public void startCrawling(@RequestParam String url) {
        // Add URL to crawling queue
        Url newUrl = new Url();
        newUrl.setId(UUID.randomUUID().toString());
        newUrl.setUrl(url);
        try {
            newUrl.setDomain(new URL(url).getHost());
        } catch (Exception e) {
            newUrl.setDomain("unknown");
        }
        newUrl.setPriority(10);
        
        // Save URL and start crawling
        // crawlerService.crawlUrl(newUrl.getId());
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
@EnableAsync
public class SearchEngineApplication {
    public static void main(String[] args) {
        SpringApplication.run(SearchEngineApplication.class, args);
    }
}
```

## Scalability Considerations

### Crawling Optimization
- **Distributed Crawling**: Use multiple crawler instances
- **Rate Limiting**: Respect robots.txt and implement polite crawling
- **URL Frontier**: Use priority queues for URL management

### Search Performance
- **Inverted Index**: Use distributed search engines (Elasticsearch)
- **Caching**: Cache popular search results
- **Sharding**: Distribute index across multiple nodes

### Ranking Algorithms
- **PageRank**: Implement link-based ranking
- **TF-IDF**: Use term frequency-inverse document frequency
- **Machine Learning**: Incorporate user behavior signals

## Capacity Planning

### Assumptions
- 10B web pages indexed
- 100K queries per second
- Average page size: 50KB
- Average query response time: <100ms

### Storage
- Web pages: 10B * 50KB = 500TB
- Inverted index: 10B * 1KB = 10TB
- URLs: 10B * 0.5KB = 5TB
- Total: ~515TB

### Bandwidth
- Crawling: 1M pages/day * 50KB = 50GB/day
- Search: 100K * 1KB = 100MB/s
- Total: ~100MB/s + 50GB/day

### Servers
- Crawlers: 100+ instances
- Search servers: 50+ instances
- Database: 1 master + 20 read replicas
- Search index: 10 Elasticsearch clusters
