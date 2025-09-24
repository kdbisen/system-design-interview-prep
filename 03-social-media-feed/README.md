# 3. Social Media Feed System

## Problem Statement

Design a social media feed system like Facebook or Twitter that supports:
- User posts and content creation
- Follow/unfollow relationships
- Personalized news feed
- Real-time updates
- Content engagement (likes, comments, shares)
- Content recommendation

## Requirements

### Functional Requirements
- Create, read, update, delete posts
- Follow/unfollow other users
- Personalized news feed based on following
- Real-time feed updates
- Like, comment, and share posts
- User profiles and timelines
- Content search and discovery
- Trending topics and hashtags

### Non-Functional Requirements
- Low latency feed generation (< 200ms)
- High availability (99.9%)
- Scalable to 1B users
- Support 10M posts per day
- Real-time updates
- Content ranking and personalization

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
│  Feed        │  │  User        │  │  Content     │
│  Service     │  │  Service     │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
                    ┌───────▼──────┐
                    │  Message     │
                    │  Queue       │
                    └───────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Feed        │  │  User           │  │  Content     │
│  Database    │  │  Database       │  │  Storage     │
│  (Cassandra) │  │  (PostgreSQL)   │  │  (S3)        │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **Feed Service**: Generate and serve personalized feeds
2. **User Service**: Manage user profiles and relationships
3. **Content Service**: Handle posts, media, and content
4. **Recommendation Service**: Personalize content and suggestions
5. **Search Service**: Index and search content
6. **Notification Service**: Send real-time updates

### Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    display_name VARCHAR(100),
    bio TEXT,
    avatar_url TEXT,
    follower_count INT DEFAULT 0,
    following_count INT DEFAULT 0,
    post_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_username (username),
    INDEX idx_email (email)
);

-- User relationships (follows)
CREATE TABLE user_follows (
    follower_id UUID NOT NULL REFERENCES users(id),
    following_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (follower_id, following_id),
    INDEX idx_follower (follower_id),
    INDEX idx_following (following_id)
);

-- Posts table
CREATE TABLE posts (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    content TEXT NOT NULL,
    media_urls JSON,
    post_type VARCHAR(20) DEFAULT 'text', -- 'text', 'image', 'video', 'poll'
    visibility VARCHAR(20) DEFAULT 'public', -- 'public', 'followers', 'private'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_created_at (created_at),
    INDEX idx_post_type (post_type)
);

-- Post engagement
CREATE TABLE post_engagement (
    id UUID PRIMARY KEY,
    post_id UUID NOT NULL REFERENCES posts(id),
    user_id UUID NOT NULL REFERENCES users(id),
    engagement_type VARCHAR(20) NOT NULL, -- 'like', 'comment', 'share', 'bookmark'
    content TEXT, -- for comments
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_post_id (post_id),
    INDEX idx_user_id (user_id),
    INDEX idx_engagement_type (engagement_type)
);

-- User feed cache (pre-computed feeds)
CREATE TABLE user_feeds (
    user_id UUID NOT NULL REFERENCES users(id),
    post_id UUID NOT NULL REFERENCES posts(id),
    score DECIMAL(10,2) NOT NULL, -- ranking score
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, post_id),
    INDEX idx_user_score (user_id, score DESC),
    INDEX idx_post_id (post_id)
);

-- Hashtags
CREATE TABLE hashtags (
    id UUID PRIMARY KEY,
    tag VARCHAR(100) UNIQUE NOT NULL,
    post_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_tag (tag)
);

-- Post hashtags
CREATE TABLE post_hashtags (
    post_id UUID NOT NULL REFERENCES posts(id),
    hashtag_id UUID NOT NULL REFERENCES hashtags(id),
    PRIMARY KEY (post_id, hashtag_id),
    INDEX idx_post_id (post_id),
    INDEX idx_hashtag_id (hashtag_id)
);
```

### API Design

```http
# Create post
POST /api/v1/posts
{
    "content": "Hello world! #hello #social",
    "media_urls": ["https://example.com/image.jpg"],
    "post_type": "text",
    "visibility": "public"
}

# Get user feed
GET /api/v1/feed?limit=20&offset=0
Response:
{
    "posts": [
        {
            "id": "post-123",
            "user": {
                "id": "user-456",
                "username": "john_doe",
                "display_name": "John Doe",
                "avatar_url": "https://example.com/avatar.jpg"
            },
            "content": "Hello world!",
            "media_urls": [],
            "engagement": {
                "likes": 15,
                "comments": 3,
                "shares": 2
            },
            "created_at": "2024-01-01T12:00:00Z",
            "user_engagement": {
                "liked": true,
                "bookmarked": false
            }
        }
    ],
    "has_more": true
}

# Follow user
POST /api/v1/users/{userId}/follow

# Get user timeline
GET /api/v1/users/{userId}/timeline?limit=20&offset=0

# Like post
POST /api/v1/posts/{postId}/like

# Comment on post
POST /api/v1/posts/{postId}/comments
{
    "content": "Great post!"
}

# Search posts
GET /api/v1/search/posts?q=hello&limit=20&offset=0
```

## Implementation

### Feed Service

```java
package com.social.feed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.stereotype.Service;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.repository.query.Param;
import org.springframework.data.jpa.repository.Query;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.math.BigDecimal;

// Entity Classes
@Entity
@Table(name = "users")
public class User {
    @Id
    private String id;
    
    @Column(unique = true, nullable = false)
    private String username;
    
    @Column(unique = true, nullable = false)
    private String email;
    
    private String displayName;
    private String bio;
    private String avatarUrl;
    private int followerCount = 0;
    private int followingCount = 0;
    private int postCount = 0;
    
    @CreationTimestamp
    private LocalDateTime createdAt;
    
    @UpdateTimestamp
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
    
    public String getDisplayName() { return displayName; }
    public void setDisplayName(String displayName) { this.displayName = displayName; }
    
    public String getBio() { return bio; }
    public void setBio(String bio) { this.bio = bio; }
    
    public String getAvatarUrl() { return avatarUrl; }
    public void setAvatarUrl(String avatarUrl) { this.avatarUrl = avatarUrl; }
    
    public int getFollowerCount() { return followerCount; }
    public void setFollowerCount(int followerCount) { this.followerCount = followerCount; }
    
    public int getFollowingCount() { return followingCount; }
    public void setFollowingCount(int followingCount) { this.followingCount = followingCount; }
    
    public int getPostCount() { return postCount; }
    public void setPostCount(int postCount) { this.postCount = postCount; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "posts")
public class Post {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @Column(nullable = false, columnDefinition = "TEXT")
    private String content;
    
    @Column(columnDefinition = "JSON")
    private String mediaUrls;
    
    private String postType = "text";
    private String visibility = "public";
    
    @CreationTimestamp
    private LocalDateTime createdAt;
    
    @UpdateTimestamp
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Post() {}
    
    public Post(String id, User user, String content) {
        this.id = id;
        this.user = user;
        this.content = content;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public String getMediaUrls() { return mediaUrls; }
    public void setMediaUrls(String mediaUrls) { this.mediaUrls = mediaUrls; }
    
    public String getPostType() { return postType; }
    public void setPostType(String postType) { this.postType = postType; }
    
    public String getVisibility() { return visibility; }
    public void setVisibility(String visibility) { this.visibility = visibility; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "user_follows")
public class UserFollow {
    @EmbeddedId
    private UserFollowId id;
    
    @CreationTimestamp
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public UserFollow() {}
    
    public UserFollow(String followerId, String followingId) {
        this.id = new UserFollowId(followerId, followingId);
    }
    
    public UserFollowId getId() { return id; }
    public void setId(UserFollowId id) { this.id = id; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

@Embeddable
public class UserFollowId implements Serializable {
    private String followerId;
    private String followingId;
    
    public UserFollowId() {}
    
    public UserFollowId(String followerId, String followingId) {
        this.followerId = followerId;
        this.followingId = followingId;
    }
    
    // Getters and setters
    public String getFollowerId() { return followerId; }
    public void setFollowerId(String followerId) { this.followerId = followerId; }
    
    public String getFollowingId() { return followingId; }
    public void setFollowingId(String followingId) { this.followingId = followingId; }
}

@Entity
@Table(name = "post_engagement")
public class PostEngagement {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "post_id", nullable = false)
    private Post post;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    private String engagementType; // 'like', 'comment', 'share', 'bookmark'
    private String content; // for comments
    
    @CreationTimestamp
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public PostEngagement() {}
    
    public PostEngagement(String id, Post post, User user, String engagementType) {
        this.id = id;
        this.post = post;
        this.user = user;
        this.engagementType = engagementType;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Post getPost() { return post; }
    public void setPost(Post post) { this.post = post; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public String getEngagementType() { return engagementType; }
    public void setEngagementType(String engagementType) { this.engagementType = engagementType; }
    
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

// Repository Interfaces
@Repository
public interface UserRepository extends JpaRepository<User, String> {
    Optional<User> findByUsername(String username);
    Optional<User> findByEmail(String email);
    
    @Query("SELECT u FROM User u WHERE u.username LIKE %:query% OR u.displayName LIKE %:query%")
    List<User> searchUsers(@Param("query") String query);
}

@Repository
public interface PostRepository extends JpaRepository<Post, String> {
    List<Post> findByUserIdOrderByCreatedAtDesc(String userId, Pageable pageable);
    
    @Query("SELECT p FROM Post p WHERE p.user.id IN :userIds ORDER BY p.createdAt DESC")
    List<Post> findByUserIdsOrderByCreatedAtDesc(@Param("userIds") List<String> userIds, Pageable pageable);
    
    @Query("SELECT p FROM Post p WHERE p.content LIKE %:query% ORDER BY p.createdAt DESC")
    List<Post> searchPosts(@Param("query") String query, Pageable pageable);
}

@Repository
public interface UserFollowRepository extends JpaRepository<UserFollow, UserFollowId> {
    List<UserFollow> findByFollowerId(String followerId);
    List<UserFollow> findByFollowingId(String followingId);
    
    boolean existsByFollowerIdAndFollowingId(String followerId, String followingId);
    
    @Query("SELECT uf.followingId FROM UserFollow uf WHERE uf.followerId = :followerId")
    List<String> findFollowingIdsByFollowerId(@Param("followerId") String followerId);
}

@Repository
public interface PostEngagementRepository extends JpaRepository<PostEngagement, String> {
    List<PostEngagement> findByPostIdAndEngagementType(String postId, String engagementType);
    
    boolean existsByPostIdAndUserIdAndEngagementType(String postId, String userId, String engagementType);
    
    @Query("SELECT COUNT(pe) FROM PostEngagement pe WHERE pe.post.id = :postId AND pe.engagementType = :engagementType")
    long countByPostIdAndEngagementType(@Param("postId") String postId, @Param("engagementType") String engagementType);
}

// Service Classes
@Service
public class FeedService {
    
    @Autowired
    private PostRepository postRepository;
    
    @Autowired
    private UserFollowRepository userFollowRepository;
    
    @Autowired
    private PostEngagementRepository postEngagementRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    public List<Post> getUserFeed(String userId, int limit, int offset) {
        // Get users that the current user follows
        List<String> followingIds = userFollowRepository.findFollowingIdsByFollowerId(userId);
        
        if (followingIds.isEmpty()) {
            return new ArrayList<>();
        }
        
        // Get posts from followed users
        Pageable pageable = PageRequest.of(offset / limit, limit);
        List<Post> posts = postRepository.findByUserIdsOrderByCreatedAtDesc(followingIds, pageable);
        
        // Add engagement data to posts
        return posts.stream()
            .map(this::enrichPostWithEngagement)
            .collect(Collectors.toList());
    }
    
    public List<Post> getUserTimeline(String userId, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return postRepository.findByUserIdOrderByCreatedAtDesc(userId, pageable)
            .stream()
            .map(this::enrichPostWithEngagement)
            .collect(Collectors.toList());
    }
    
    private Post enrichPostWithEngagement(Post post) {
        // This would typically be done with a single query or cached data
        // For simplicity, we'll add engagement counts
        return post;
    }
    
    public void precomputeFeed(String userId) {
        // Pre-compute feed for better performance
        List<String> followingIds = userFollowRepository.findFollowingIdsByFollowerId(userId);
        
        if (!followingIds.isEmpty()) {
            Pageable pageable = PageRequest.of(0, 1000); // Get recent posts
            List<Post> posts = postRepository.findByUserIdsOrderByCreatedAtDesc(followingIds, pageable);
            
            // Store pre-computed feed in cache or separate table
            // This would be implemented with Redis or a dedicated feed table
        }
    }
}

@Service
public class PostService {
    
    @Autowired
    private PostRepository postRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private PostEngagementRepository postEngagementRepository;
    
    public Post createPost(String userId, String content, String postType, String visibility) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        Post post = new Post();
        post.setId(UUID.randomUUID().toString());
        post.setUser(user);
        post.setContent(content);
        post.setPostType(postType);
        post.setVisibility(visibility);
        
        Post savedPost = postRepository.save(post);
        
        // Update user post count
        user.setPostCount(user.getPostCount() + 1);
        userRepository.save(user);
        
        return savedPost;
    }
    
    public Post getPost(String postId) {
        return postRepository.findById(postId)
            .orElseThrow(() -> new RuntimeException("Post not found"));
    }
    
    public List<Post> searchPosts(String query, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return postRepository.searchPosts(query, pageable);
    }
    
    public void likePost(String postId, String userId) {
        // Check if already liked
        if (postEngagementRepository.existsByPostIdAndUserIdAndEngagementType(postId, userId, "like")) {
            return; // Already liked
        }
        
        Post post = getPost(postId);
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        PostEngagement engagement = new PostEngagement();
        engagement.setId(UUID.randomUUID().toString());
        engagement.setPost(post);
        engagement.setUser(user);
        engagement.setEngagementType("like");
        
        postEngagementRepository.save(engagement);
    }
    
    public void unlikePost(String postId, String userId) {
        PostEngagement engagement = postEngagementRepository
            .findByPostIdAndUserIdAndEngagementType(postId, userId, "like")
            .stream()
            .findFirst()
            .orElse(null);
        
        if (engagement != null) {
            postEngagementRepository.delete(engagement);
        }
    }
    
    public PostEngagement commentOnPost(String postId, String userId, String content) {
        Post post = getPost(postId);
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        PostEngagement comment = new PostEngagement();
        comment.setId(UUID.randomUUID().toString());
        comment.setPost(post);
        comment.setUser(user);
        comment.setEngagementType("comment");
        comment.setContent(content);
        
        return postEngagementRepository.save(comment);
    }
    
    public long getPostLikeCount(String postId) {
        return postEngagementRepository.countByPostIdAndEngagementType(postId, "like");
    }
    
    public List<PostEngagement> getPostComments(String postId) {
        return postEngagementRepository.findByPostIdAndEngagementType(postId, "comment");
    }
}

@Service
public class UserService {
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private UserFollowRepository userFollowRepository;
    
    public User createUser(String username, String email, String displayName) {
        User user = new User();
        user.setId(UUID.randomUUID().toString());
        user.setUsername(username);
        user.setEmail(email);
        user.setDisplayName(displayName);
        
        return userRepository.save(user);
    }
    
    public User getUser(String userId) {
        return userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
    }
    
    public User getUserByUsername(String username) {
        return userRepository.findByUsername(username)
            .orElseThrow(() -> new RuntimeException("User not found"));
    }
    
    public void followUser(String followerId, String followingId) {
        if (followerId.equals(followingId)) {
            throw new RuntimeException("Cannot follow yourself");
        }
        
        if (userFollowRepository.existsByFollowerIdAndFollowingId(followerId, followingId)) {
            return; // Already following
        }
        
        UserFollow follow = new UserFollow(followerId, followingId);
        userFollowRepository.save(follow);
        
        // Update follower counts
        User follower = getUser(followerId);
        User following = getUser(followingId);
        
        follower.setFollowingCount(follower.getFollowingCount() + 1);
        following.setFollowerCount(following.getFollowerCount() + 1);
        
        userRepository.save(follower);
        userRepository.save(following);
    }
    
    public void unfollowUser(String followerId, String followingId) {
        UserFollow follow = userFollowRepository
            .findByFollowerIdAndFollowingId(followerId, followingId)
            .orElse(null);
        
        if (follow != null) {
            userFollowRepository.delete(follow);
            
            // Update follower counts
            User follower = getUser(followerId);
            User following = getUser(followingId);
            
            follower.setFollowingCount(follower.getFollowingCount() - 1);
            following.setFollowerCount(following.getFollowerCount() - 1);
            
            userRepository.save(follower);
            userRepository.save(following);
        }
    }
    
    public List<User> getFollowers(String userId) {
        return userFollowRepository.findByFollowingId(userId)
            .stream()
            .map(follow -> getUser(follow.getId().getFollowerId()))
            .collect(Collectors.toList());
    }
    
    public List<User> getFollowing(String userId) {
        return userFollowRepository.findByFollowerId(userId)
            .stream()
            .map(follow -> getUser(follow.getId().getFollowingId()))
            .collect(Collectors.toList());
    }
    
    public List<User> searchUsers(String query) {
        return userRepository.searchUsers(query);
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class SocialMediaController {
    
    @Autowired
    private FeedService feedService;
    
    @Autowired
    private PostService postService;
    
    @Autowired
    private UserService userService;
    
    @GetMapping("/feed")
    public Map<String, Object> getUserFeed(
            @RequestParam String userId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        List<Post> posts = feedService.getUserFeed(userId, limit, offset);
        
        Map<String, Object> response = new HashMap<>();
        response.put("posts", posts);
        response.put("has_more", posts.size() == limit);
        return response;
    }
    
    @GetMapping("/users/{userId}/timeline")
    public List<Post> getUserTimeline(
            @PathVariable String userId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return feedService.getUserTimeline(userId, limit, offset);
    }
    
    @PostMapping("/posts")
    public Post createPost(@RequestBody Map<String, String> request) {
        String userId = request.get("userId");
        String content = request.get("content");
        String postType = request.getOrDefault("postType", "text");
        String visibility = request.getOrDefault("visibility", "public");
        
        return postService.createPost(userId, content, postType, visibility);
    }
    
    @GetMapping("/posts/{postId}")
    public Post getPost(@PathVariable String postId) {
        return postService.getPost(postId);
    }
    
    @PostMapping("/posts/{postId}/like")
    public void likePost(@PathVariable String postId, @RequestBody Map<String, String> request) {
        String userId = request.get("userId");
        postService.likePost(postId, userId);
    }
    
    @DeleteMapping("/posts/{postId}/like")
    public void unlikePost(@PathVariable String postId, @RequestBody Map<String, String> request) {
        String userId = request.get("userId");
        postService.unlikePost(postId, userId);
    }
    
    @PostMapping("/posts/{postId}/comments")
    public PostEngagement commentOnPost(@PathVariable String postId, @RequestBody Map<String, String> request) {
        String userId = request.get("userId");
        String content = request.get("content");
        return postService.commentOnPost(postId, userId, content);
    }
    
    @PostMapping("/users/{userId}/follow")
    public void followUser(@PathVariable String userId, @RequestBody Map<String, String> request) {
        String followerId = request.get("followerId");
        userService.followUser(followerId, userId);
    }
    
    @DeleteMapping("/users/{userId}/follow")
    public void unfollowUser(@PathVariable String userId, @RequestBody Map<String, String> request) {
        String followerId = request.get("followerId");
        userService.unfollowUser(followerId, userId);
    }
    
    @GetMapping("/search/posts")
    public List<Post> searchPosts(
            @RequestParam String q,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return postService.searchPosts(q, limit, offset);
    }
    
    @GetMapping("/search/users")
    public List<User> searchUsers(@RequestParam String q) {
        return userService.searchUsers(q);
    }
}

// Main Application
@SpringBootApplication
public class SocialMediaApplication {
    public static void main(String[] args) {
        SpringApplication.run(SocialMediaApplication.class, args);
    }
}
```

## Scalability Considerations

### Database Scaling
- **Read Replicas**: Use read replicas for feed queries
- **Sharding**: Shard posts by user_id or time
- **Partitioning**: Partition engagement tables by post_id

### Feed Generation
- **Pre-computation**: Pre-compute feeds for active users
- **Caching**: Cache popular posts and user feeds
- **Fan-out**: Use push model for active users, pull for inactive

### Performance Optimizations
- **Batch Operations**: Batch database writes
- **Async Processing**: Process engagement updates asynchronously
- **CDN**: Cache media files and user avatars

## Capacity Planning

### Assumptions
- 1B users
- 10M posts per day
- 100M engagements per day
- Average post size: 500 bytes

### Storage
- Posts: 10M * 500 bytes = 5GB per day
- Engagements: 100M * 100 bytes = 10GB per day
- User data: 1B * 1KB = 1TB
- Total: ~15GB per day + 1TB base

### Bandwidth
- Feed requests: 1B * 0.5KB = 500MB/s
- Post creation: 10M * 0.5KB / 86400 = 58KB/s
- Total: ~500MB/s

### Servers
- Feed servers: 100-200 instances
- Database: 1 master + 10 read replicas
- Cache: 10 Redis instances
- Search: 5 Elasticsearch nodes
