# 4. Video Streaming Platform (Netflix/YouTube)

## Problem Statement

Design a video streaming platform like Netflix or YouTube that supports:
- Video upload and processing
- Adaptive bitrate streaming
- Content delivery network (CDN)
- User subscriptions and recommendations
- Real-time streaming analytics

## Requirements

### Functional Requirements
- Upload and process videos
- Stream videos with adaptive bitrate
- User authentication and subscriptions
- Content recommendations
- Search and discovery
- Comments and ratings
- Live streaming
- Video analytics

### Non-Functional Requirements
- Low latency streaming (< 2 seconds)
- High availability (99.9%)
- Scalable to 1B users
- Support 4K video streaming
- Global content delivery
- Handle 100M concurrent streams

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Mobile    │    │   Web       │    │   Smart TV  │
│   Client    │    │   Client    │    │   Client    │
└─────────────┘    └─────────────┘    └─────────────┘
       │                   │                   │
       └───────────────────┼───────────────────┘
                           │
                    ┌─────────────┐
                    │     CDN     │
                    │  (CloudFront)│
                    └─────────────┘
                           │
                    ┌─────────────┐
                    │  Load       │
                    │  Balancer   │
                    └─────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
│  Video       │  │  User        │  │  Recommendation│
│  Service     │  │  Service     │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Message     │
                    │  Queue      │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Video       │  │  User           │  │  Analytics   │
│  Storage     │  │  Database       │  │  Database    │
│  (S3)        │  │  (PostgreSQL)   │  │  (ClickHouse)│
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **Video Upload Service**: Handle video uploads and processing
2. **Transcoding Service**: Convert videos to multiple formats/bitrates
3. **CDN**: Distribute video content globally
4. **User Service**: Manage users and subscriptions
5. **Recommendation Service**: Suggest content to users
6. **Analytics Service**: Track viewing metrics

### Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    subscription_type VARCHAR(20) DEFAULT 'free', -- 'free', 'premium', 'family'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Videos table
CREATE TABLE videos (
    id UUID PRIMARY KEY,
    title VARCHAR(200) NOT NULL,
    description TEXT,
    duration INT NOT NULL, -- in seconds
    thumbnail_url TEXT,
    video_url TEXT,
    status VARCHAR(20) DEFAULT 'processing', -- 'processing', 'ready', 'failed'
    uploader_id UUID NOT NULL REFERENCES users(id),
    category VARCHAR(50),
    tags JSON,
    view_count BIGINT DEFAULT 0,
    like_count INT DEFAULT 0,
    dislike_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_uploader_id (uploader_id),
    INDEX idx_category (category),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
);

-- Video formats (different bitrates)
CREATE TABLE video_formats (
    id UUID PRIMARY KEY,
    video_id UUID NOT NULL REFERENCES videos(id),
    format_name VARCHAR(20) NOT NULL, -- '360p', '720p', '1080p', '4K'
    bitrate INT NOT NULL,
    file_size BIGINT NOT NULL,
    file_url TEXT NOT NULL,
    INDEX idx_video_id (video_id),
    INDEX idx_format_name (format_name)
);

-- User watch history
CREATE TABLE watch_history (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    video_id UUID NOT NULL REFERENCES videos(id),
    watch_time INT NOT NULL, -- seconds watched
    completion_percentage DECIMAL(5,2),
    watched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_video_id (video_id),
    INDEX idx_watched_at (watched_at)
);

-- User ratings
CREATE TABLE video_ratings (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    video_id UUID NOT NULL REFERENCES videos(id),
    rating INT NOT NULL CHECK (rating >= 1 AND rating <= 5),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_user_video_rating (user_id, video_id),
    INDEX idx_video_id (video_id),
    INDEX idx_rating (rating)
);

-- Comments
CREATE TABLE comments (
    id UUID PRIMARY KEY,
    video_id UUID NOT NULL REFERENCES videos(id),
    user_id UUID NOT NULL REFERENCES users(id),
    content TEXT NOT NULL,
    parent_comment_id UUID REFERENCES comments(id),
    like_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_video_id (video_id),
    INDEX idx_user_id (user_id),
    INDEX idx_parent_comment_id (parent_comment_id)
);

-- Playlists
CREATE TABLE playlists (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    description TEXT,
    user_id UUID NOT NULL REFERENCES users(id),
    is_public BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id)
);

-- Playlist videos
CREATE TABLE playlist_videos (
    playlist_id UUID NOT NULL REFERENCES playlists(id),
    video_id UUID NOT NULL REFERENCES videos(id),
    position INT NOT NULL,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (playlist_id, video_id),
    INDEX idx_playlist_position (playlist_id, position)
);
```

### API Design

```http
# Upload video
POST /api/v1/videos/upload
Content-Type: multipart/form-data
{
    "file": "video.mp4",
    "title": "My Video",
    "description": "Video description",
    "category": "entertainment"
}

# Get video details
GET /api/v1/videos/{videoId}
Response:
{
    "id": "video-123",
    "title": "My Video",
    "description": "Video description",
    "duration": 300,
    "thumbnail_url": "https://cdn.example.com/thumb.jpg",
    "formats": [
        {
            "format_name": "720p",
            "bitrate": 2500000,
            "file_url": "https://cdn.example.com/video_720p.m3u8"
        }
    ],
    "uploader": {
        "id": "user-456",
        "username": "john_doe"
    },
    "view_count": 1500,
    "like_count": 25,
    "rating": 4.5
}

# Stream video
GET /api/v1/videos/{videoId}/stream?format=720p
Response: HLS stream (m3u8 playlist)

# Search videos
GET /api/v1/search/videos?q=music&limit=20&offset=0

# Get user recommendations
GET /api/v1/recommendations?limit=20

# Rate video
POST /api/v1/videos/{videoId}/rate
{
    "rating": 5
}

# Add comment
POST /api/v1/videos/{videoId}/comments
{
    "content": "Great video!"
}
```

## Implementation

### Video Streaming Service

```java
package com.video.streaming;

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
import org.springframework.web.multipart.MultipartFile;

import javax.persistence.*;
import java.io.Serializable;
import java.util.*;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

// Entity Classes
@Entity
@Table(name = "users")
@EntityListeners(AuditingEntityListener.class)
public class User {
    @Id
    private String id;
    
    @Column(unique = true, nullable = false)
    private String username;
    
    @Column(unique = true, nullable = false)
    private String email;
    
    private String subscriptionType = "free";
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public User() {}
    
    public User(String id, String username, String email) {
        this.id = id;
        this.username = username;
        this.email = email;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    
    public String getSubscriptionType() { return subscriptionType; }
    public void setSubscriptionType(String subscriptionType) { this.subscriptionType = subscriptionType; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "videos")
@EntityListeners(AuditingEntityListener.class)
public class Video {
    @Id
    private String id;
    
    private String title;
    private String description;
    private int duration; // in seconds
    private String thumbnailUrl;
    private String videoUrl;
    private String status = "processing";
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "uploader_id", nullable = false)
    private User uploader;
    
    private String category;
    private String tags; // JSON string
    private long viewCount = 0;
    private int likeCount = 0;
    private int dislikeCount = 0;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Video() {}
    
    public Video(String id, String title, User uploader) {
        this.id = id;
        this.title = title;
        this.uploader = uploader;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getTitle() { return title; }
    public void setTitle(String title) { this.title = title; }
    
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    
    public int getDuration() { return duration; }
    public void setDuration(int duration) { this.duration = duration; }
    
    public String getThumbnailUrl() { return thumbnailUrl; }
    public void setThumbnailUrl(String thumbnailUrl) { this.thumbnailUrl = thumbnailUrl; }
    
    public String getVideoUrl() { return videoUrl; }
    public void setVideoUrl(String videoUrl) { this.videoUrl = videoUrl; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public User getUploader() { return uploader; }
    public void setUploader(User uploader) { this.uploader = uploader; }
    
    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }
    
    public String getTags() { return tags; }
    public void setTags(String tags) { this.tags = tags; }
    
    public long getViewCount() { return viewCount; }
    public void setViewCount(long viewCount) { this.viewCount = viewCount; }
    
    public int getLikeCount() { return likeCount; }
    public void setLikeCount(int likeCount) { this.likeCount = likeCount; }
    
    public int getDislikeCount() { return dislikeCount; }
    public void setDislikeCount(int dislikeCount) { this.dislikeCount = dislikeCount; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "video_formats")
public class VideoFormat {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "video_id", nullable = false)
    private Video video;
    
    private String formatName; // '360p', '720p', '1080p', '4K'
    private int bitrate;
    private long fileSize;
    private String fileUrl;
    
    // Constructors, getters, setters
    public VideoFormat() {}
    
    public VideoFormat(String id, Video video, String formatName, int bitrate, String fileUrl) {
        this.id = id;
        this.video = video;
        this.formatName = formatName;
        this.bitrate = bitrate;
        this.fileUrl = fileUrl;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Video getVideo() { return video; }
    public void setVideo(Video video) { this.video = video; }
    
    public String getFormatName() { return formatName; }
    public void setFormatName(String formatName) { this.formatName = formatName; }
    
    public int getBitrate() { return bitrate; }
    public void setBitrate(int bitrate) { this.bitrate = bitrate; }
    
    public long getFileSize() { return fileSize; }
    public void setFileSize(long fileSize) { this.fileSize = fileSize; }
    
    public String getFileUrl() { return fileUrl; }
    public void setFileUrl(String fileUrl) { this.fileUrl = fileUrl; }
}

@Entity
@Table(name = "watch_history")
@EntityListeners(AuditingEntityListener.class)
public class WatchHistory {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "video_id", nullable = false)
    private Video video;
    
    private int watchTime; // seconds watched
    private BigDecimal completionPercentage;
    
    @CreatedDate
    private LocalDateTime watchedAt;
    
    // Constructors, getters, setters
    public WatchHistory() {}
    
    public WatchHistory(String id, User user, Video video, int watchTime) {
        this.id = id;
        this.user = user;
        this.video = video;
        this.watchTime = watchTime;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public Video getVideo() { return video; }
    public void setVideo(Video video) { this.video = video; }
    
    public int getWatchTime() { return watchTime; }
    public void setWatchTime(int watchTime) { this.watchTime = watchTime; }
    
    public BigDecimal getCompletionPercentage() { return completionPercentage; }
    public void setCompletionPercentage(BigDecimal completionPercentage) { this.completionPercentage = completionPercentage; }
    
    public LocalDateTime getWatchedAt() { return watchedAt; }
    public void setWatchedAt(LocalDateTime watchedAt) { this.watchedAt = watchedAt; }
}

@Entity
@Table(name = "video_ratings")
@EntityListeners(AuditingEntityListener.class)
public class VideoRating {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "video_id", nullable = false)
    private Video video;
    
    @Column(nullable = false)
    private int rating; // 1-5
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public VideoRating() {}
    
    public VideoRating(String id, User user, Video video, int rating) {
        this.id = id;
        this.user = user;
        this.video = video;
        this.rating = rating;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public Video getVideo() { return video; }
    public void setVideo(Video video) { this.video = video; }
    
    public int getRating() { return rating; }
    public void setRating(int rating) { this.rating = rating; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

// Repository Interfaces
@Repository
public interface UserRepository extends JpaRepository<User, String> {
    Optional<User> findByUsername(String username);
    Optional<User> findByEmail(String email);
}

@Repository
public interface VideoRepository extends JpaRepository<Video, String> {
    List<Video> findByUploaderIdOrderByCreatedAtDesc(String uploaderId, Pageable pageable);
    List<Video> findByCategoryOrderByCreatedAtDesc(String category, Pageable pageable);
    List<Video> findByStatusOrderByCreatedAtDesc(String status, Pageable pageable);
    
    @Query("SELECT v FROM Video v WHERE v.title LIKE %:query% OR v.description LIKE %:query% ORDER BY v.createdAt DESC")
    List<Video> searchVideos(@Param("query") String query, Pageable pageable);
    
    @Query("SELECT v FROM Video v ORDER BY v.viewCount DESC")
    List<Video> findTrendingVideos(Pageable pageable);
}

@Repository
public interface VideoFormatRepository extends JpaRepository<VideoFormat, String> {
    List<VideoFormat> findByVideoId(String videoId);
    Optional<VideoFormat> findByVideoIdAndFormatName(String videoId, String formatName);
}

@Repository
public interface WatchHistoryRepository extends JpaRepository<WatchHistory, String> {
    List<WatchHistory> findByUserIdOrderByWatchedAtDesc(String userId, Pageable pageable);
    List<WatchHistory> findByVideoIdOrderByWatchedAtDesc(String videoId, Pageable pageable);
    
    @Query("SELECT COUNT(wh) FROM WatchHistory wh WHERE wh.video.id = :videoId")
    long countByVideoId(@Param("videoId") String videoId);
}

@Repository
public interface VideoRatingRepository extends JpaRepository<VideoRating, String> {
    Optional<VideoRating> findByUserIdAndVideoId(String userId, String videoId);
    List<VideoRating> findByVideoId(String videoId);
    
    @Query("SELECT AVG(vr.rating) FROM VideoRating vr WHERE vr.video.id = :videoId")
    Double getAverageRatingByVideoId(@Param("videoId") String videoId);
}

// Service Classes
@Service
public class VideoService {
    
    @Autowired
    private VideoRepository videoRepository;
    
    @Autowired
    private VideoFormatRepository videoFormatRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private WatchHistoryRepository watchHistoryRepository;
    
    @Autowired
    private VideoRatingRepository videoRatingRepository;
    
    public Video uploadVideo(String uploaderId, String title, String description, 
                           String category, MultipartFile file) {
        User uploader = userRepository.findById(uploaderId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        Video video = new Video();
        video.setId(UUID.randomUUID().toString());
        video.setTitle(title);
        video.setDescription(description);
        video.setCategory(category);
        video.setUploader(uploader);
        video.setStatus("processing");
        
        Video savedVideo = videoRepository.save(video);
        
        // Process video asynchronously
        processVideoAsync(savedVideo, file);
        
        return savedVideo;
    }
    
    private void processVideoAsync(Video video, MultipartFile file) {
        // This would be implemented with a message queue (e.g., RabbitMQ, SQS)
        // For now, we'll simulate the processing
        CompletableFuture.runAsync(() -> {
            try {
                // Simulate video processing
                Thread.sleep(5000);
                
                // Create different formats
                createVideoFormats(video, file);
                
                // Update video status
                video.setStatus("ready");
                videoRepository.save(video);
                
            } catch (Exception e) {
                video.setStatus("failed");
                videoRepository.save(video);
            }
        });
    }
    
    private void createVideoFormats(Video video, MultipartFile file) {
        // Create different quality formats
        String[] formats = {"360p", "720p", "1080p", "4K"};
        int[] bitrates = {500000, 1500000, 3000000, 8000000};
        
        for (int i = 0; i < formats.length; i++) {
            VideoFormat format = new VideoFormat();
            format.setId(UUID.randomUUID().toString());
            format.setVideo(video);
            format.setFormatName(formats[i]);
            format.setBitrate(bitrates[i]);
            format.setFileSize(file.getSize() / formats.length); // Simplified
            format.setFileUrl("https://cdn.example.com/videos/" + video.getId() + "_" + formats[i] + ".m3u8");
            
            videoFormatRepository.save(format);
        }
    }
    
    public Video getVideo(String videoId) {
        return videoRepository.findById(videoId)
            .orElseThrow(() -> new RuntimeException("Video not found"));
    }
    
    public List<VideoFormat> getVideoFormats(String videoId) {
        return videoFormatRepository.findByVideoId(videoId);
    }
    
    public void recordWatchHistory(String userId, String videoId, int watchTime) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        Video video = getVideo(videoId);
        
        WatchHistory history = new WatchHistory();
        history.setId(UUID.randomUUID().toString());
        history.setUser(user);
        history.setVideo(video);
        history.setWatchTime(watchTime);
        
        // Calculate completion percentage
        BigDecimal completionPercentage = BigDecimal.valueOf(watchTime)
            .divide(BigDecimal.valueOf(video.getDuration()), 2, BigDecimal.ROUND_HALF_UP)
            .multiply(BigDecimal.valueOf(100));
        history.setCompletionPercentage(completionPercentage);
        
        watchHistoryRepository.save(history);
        
        // Update video view count
        video.setViewCount(video.getViewCount() + 1);
        videoRepository.save(video);
    }
    
    public void rateVideo(String userId, String videoId, int rating) {
        if (rating < 1 || rating > 5) {
            throw new RuntimeException("Rating must be between 1 and 5");
        }
        
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        Video video = getVideo(videoId);
        
        // Check if user already rated this video
        Optional<VideoRating> existingRating = videoRatingRepository.findByUserIdAndVideoId(userId, videoId);
        
        VideoRating videoRating;
        if (existingRating.isPresent()) {
            videoRating = existingRating.get();
            videoRating.setRating(rating);
        } else {
            videoRating = new VideoRating();
            videoRating.setId(UUID.randomUUID().toString());
            videoRating.setUser(user);
            videoRating.setVideo(video);
            videoRating.setRating(rating);
        }
        
        videoRatingRepository.save(videoRating);
    }
    
    public Double getVideoAverageRating(String videoId) {
        return videoRatingRepository.getAverageRatingByVideoId(videoId);
    }
    
    public List<Video> searchVideos(String query, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return videoRepository.searchVideos(query, pageable);
    }
    
    public List<Video> getTrendingVideos(int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return videoRepository.findTrendingVideos(pageable);
    }
    
    public List<Video> getVideosByCategory(String category, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return videoRepository.findByCategoryOrderByCreatedAtDesc(category, pageable);
    }
}

@Service
public class RecommendationService {
    
    @Autowired
    private VideoRepository videoRepository;
    
    @Autowired
    private WatchHistoryRepository watchHistoryRepository;
    
    @Autowired
    private VideoRatingRepository videoRatingRepository;
    
    public List<Video> getRecommendations(String userId, int limit) {
        // Simple recommendation algorithm based on watch history and ratings
        List<WatchHistory> watchHistory = watchHistoryRepository
            .findByUserIdOrderByWatchedAtDesc(userId, PageRequest.of(0, 100));
        
        if (watchHistory.isEmpty()) {
            // Return trending videos for new users
            return videoRepository.findTrendingVideos(PageRequest.of(0, limit));
        }
        
        // Get categories from watched videos
        Set<String> watchedCategories = watchHistory.stream()
            .map(wh -> wh.getVideo().getCategory())
            .collect(Collectors.toSet());
        
        // Find videos in similar categories
        List<Video> recommendations = new ArrayList<>();
        for (String category : watchedCategories) {
            List<Video> categoryVideos = videoRepository
                .findByCategoryOrderByCreatedAtDesc(category, PageRequest.of(0, limit / watchedCategories.size()));
            recommendations.addAll(categoryVideos);
        }
        
        // Remove already watched videos
        Set<String> watchedVideoIds = watchHistory.stream()
            .map(wh -> wh.getVideo().getId())
            .collect(Collectors.toSet());
        
        recommendations = recommendations.stream()
            .filter(video -> !watchedVideoIds.contains(video.getId()))
            .limit(limit)
            .collect(Collectors.toList());
        
        return recommendations;
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class VideoStreamingController {
    
    @Autowired
    private VideoService videoService;
    
    @Autowired
    private RecommendationService recommendationService;
    
    @PostMapping("/videos/upload")
    public Video uploadVideo(
            @RequestParam String uploaderId,
            @RequestParam String title,
            @RequestParam String description,
            @RequestParam String category,
            @RequestParam("file") MultipartFile file) {
        
        return videoService.uploadVideo(uploaderId, title, description, category, file);
    }
    
    @GetMapping("/videos/{videoId}")
    public Map<String, Object> getVideo(@PathVariable String videoId) {
        Video video = videoService.getVideo(videoId);
        List<VideoFormat> formats = videoService.getVideoFormats(videoId);
        Double averageRating = videoService.getVideoAverageRating(videoId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("video", video);
        response.put("formats", formats);
        response.put("averageRating", averageRating);
        
        return response;
    }
    
    @GetMapping("/videos/{videoId}/stream")
    public ResponseEntity<String> streamVideo(
            @PathVariable String videoId,
            @RequestParam(defaultValue = "720p") String format) {
        
        List<VideoFormat> formats = videoService.getVideoFormats(videoId);
        Optional<VideoFormat> requestedFormat = formats.stream()
            .filter(f -> f.getFormatName().equals(format))
            .findFirst();
        
        if (requestedFormat.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        
        // Return HLS playlist URL
        String playlistUrl = requestedFormat.get().getFileUrl();
        return ResponseEntity.ok(playlistUrl);
    }
    
    @PostMapping("/videos/{videoId}/watch")
    public void recordWatch(@PathVariable String videoId, @RequestBody Map<String, Object> request) {
        String userId = (String) request.get("userId");
        int watchTime = (Integer) request.get("watchTime");
        
        videoService.recordWatchHistory(userId, videoId, watchTime);
    }
    
    @PostMapping("/videos/{videoId}/rate")
    public void rateVideo(@PathVariable String videoId, @RequestBody Map<String, Object> request) {
        String userId = (String) request.get("userId");
        int rating = (Integer) request.get("rating");
        
        videoService.rateVideo(userId, videoId, rating);
    }
    
    @GetMapping("/search/videos")
    public List<Video> searchVideos(
            @RequestParam String q,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return videoService.searchVideos(q, limit, offset);
    }
    
    @GetMapping("/recommendations")
    public List<Video> getRecommendations(
            @RequestParam String userId,
            @RequestParam(defaultValue = "20") int limit) {
        
        return recommendationService.getRecommendations(userId, limit);
    }
    
    @GetMapping("/trending")
    public List<Video> getTrendingVideos(
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return videoService.getTrendingVideos(limit, offset);
    }
    
    @GetMapping("/categories/{category}/videos")
    public List<Video> getVideosByCategory(
            @PathVariable String category,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return videoService.getVideosByCategory(category, limit, offset);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class VideoStreamingApplication {
    public static void main(String[] args) {
        SpringApplication.run(VideoStreamingApplication.class, args);
    }
}
```

## Scalability Considerations

### Video Processing
- **Distributed Processing**: Use multiple transcoding workers
- **Queue System**: Process videos asynchronously with message queues
- **CDN Integration**: Distribute processed videos globally

### Streaming Optimization
- **Adaptive Bitrate**: Serve appropriate quality based on bandwidth
- **Caching**: Cache popular videos at edge locations
- **Preloading**: Preload next video segments

### Database Scaling
- **Read Replicas**: Use read replicas for video metadata queries
- **Sharding**: Shard videos by uploader_id or category
- **Analytics DB**: Use separate database for analytics (ClickHouse)

## Capacity Planning

### Assumptions
- 1B users
- 10M videos uploaded per day
- 100M concurrent streams
- Average video size: 500MB
- Average streaming bitrate: 2Mbps

### Storage
- Video files: 10M * 500MB = 5TB per day
- Metadata: 10M * 1KB = 10GB per day
- Total: ~5TB per day

### Bandwidth
- Streaming: 100M * 2Mbps = 200Tbps
- Upload: 10M * 500MB / 86400 = 58GB/s
- Total: ~200Tbps

### Servers
- Streaming servers: 1000+ instances
- Transcoding workers: 100+ instances
- Database: 1 master + 20 read replicas
- CDN: Global edge locations
