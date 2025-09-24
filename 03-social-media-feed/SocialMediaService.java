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
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;

import javax.persistence.*;
import java.io.Serializable;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.math.BigDecimal;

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
    
    private String displayName;
    private String bio;
    private String avatarUrl;
    private int followerCount = 0;
    private int followingCount = 0;
    private int postCount = 0;
    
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
@EntityListeners(AuditingEntityListener.class)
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
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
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
    
    @CreatedDate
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
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        UserFollowId that = (UserFollowId) o;
        return Objects.equals(followerId, that.followerId) &&
               Objects.equals(followingId, that.followingId);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(followerId, followingId);
    }
}

@Entity
@Table(name = "post_engagement")
@EntityListeners(AuditingEntityListener.class)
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
    
    @CreatedDate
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
        List<PostEngagement> engagements = postEngagementRepository
            .findByPostIdAndEngagementType(postId, "like");
        
        PostEngagement engagement = engagements.stream()
            .filter(e -> e.getUser().getId().equals(userId))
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
        List<UserFollow> follows = userFollowRepository.findByFollowerId(followerId);
        
        UserFollow follow = follows.stream()
            .filter(f -> f.getId().getFollowingId().equals(followingId))
            .findFirst()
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
@EnableJpaAuditing
public class SocialMediaApplication {
    public static void main(String[] args) {
        SpringApplication.run(SocialMediaApplication.class, args);
    }
}
