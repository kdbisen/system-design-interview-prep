# 8. File Storage System (Google Drive/Dropbox)

## Problem Statement

Design a file storage system like Google Drive or Dropbox that supports:
- File upload and download
- File versioning and history
- File sharing and collaboration
- Real-time synchronization
- Search and indexing
- Access control and permissions

## Requirements

### Functional Requirements
- Upload/download files of any size
- File versioning and history
- File sharing with permissions
- Real-time sync across devices
- File search and metadata
- Folder organization
- Access control (read/write/admin)

### Non-Functional Requirements
- Handle files up to 10GB
- Support 1B+ files
- Low latency (< 100ms for metadata)
- High availability (99.9%)
- Scalable to 100M users
- Data durability (99.999999999%)

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Web       │    │   Mobile    │    │   Desktop   │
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
│  File        │  │  Metadata    │  │  Sync        │
│  Service     │  │  Service    │  │  Service     │
└───────┬──────┘  └───────┬──────┘  └───────┬──────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
┌───────▼──────┐  ┌────────▼────────┐  ┌───────▼──────┐
│  Object      │  │  Metadata       │  │  Search      │
│  Storage     │  │  Database       │  │  Engine       │
│  (S3)        │  │  (PostgreSQL)   │  │  (Elasticsearch)│
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    storage_quota BIGINT DEFAULT 10737418240, -- 10GB default
    storage_used BIGINT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Files table
CREATE TABLE files (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    path VARCHAR(1000) NOT NULL,
    size BIGINT NOT NULL,
    mime_type VARCHAR(100),
    file_hash VARCHAR(64), -- SHA-256 hash
    parent_folder_id UUID REFERENCES folders(id),
    owner_id UUID NOT NULL REFERENCES users(id),
    version INT DEFAULT 1,
    is_deleted BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_owner_id (owner_id),
    INDEX idx_parent_folder_id (parent_folder_id),
    INDEX idx_path (path),
    INDEX idx_file_hash (file_hash)
);

-- File versions
CREATE TABLE file_versions (
    id UUID PRIMARY KEY,
    file_id UUID NOT NULL REFERENCES files(id),
    version_number INT NOT NULL,
    storage_key VARCHAR(500) NOT NULL, -- S3 key
    size BIGINT NOT NULL,
    file_hash VARCHAR(64),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_file_version (file_id, version_number),
    INDEX idx_file_id (file_id)
);

-- Folders table
CREATE TABLE folders (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    path VARCHAR(1000) NOT NULL,
    parent_folder_id UUID REFERENCES folders(id),
    owner_id UUID NOT NULL REFERENCES users(id),
    is_deleted BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_owner_id (owner_id),
    INDEX idx_parent_folder_id (parent_folder_id),
    INDEX idx_path (path)
);

-- File sharing
CREATE TABLE file_shares (
    id UUID PRIMARY KEY,
    file_id UUID NOT NULL REFERENCES files(id),
    shared_by UUID NOT NULL REFERENCES users(id),
    shared_with UUID REFERENCES users(id), -- NULL for public links
    permission VARCHAR(20) NOT NULL, -- 'read', 'write', 'admin'
    share_token VARCHAR(100) UNIQUE, -- For public sharing
    expires_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_file_id (file_id),
    INDEX idx_shared_with (shared_with),
    INDEX idx_share_token (share_token)
);

-- File access logs
CREATE TABLE file_access_logs (
    id UUID PRIMARY KEY,
    file_id UUID NOT NULL REFERENCES files(id),
    user_id UUID REFERENCES users(id),
    action VARCHAR(20) NOT NULL, -- 'view', 'download', 'edit', 'share'
    ip_address VARCHAR(45),
    user_agent TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_file_id (file_id),
    INDEX idx_user_id (user_id),
    INDEX idx_created_at (created_at)
);
```

## Implementation

### File Storage Service

```java
package com.storage.file;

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
import org.springframework.transaction.annotation.Transactional;

import javax.persistence.*;
import java.io.Serializable;
import java.util.*;
import java.time.LocalDateTime;
import java.util.stream.Collectors;
import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;
import java.io.InputStream;
import java.io.ByteArrayOutputStream;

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
    
    private long storageQuota = 10737418240L; // 10GB
    private long storageUsed = 0;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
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
    
    public long getStorageQuota() { return storageQuota; }
    public void setStorageQuota(long storageQuota) { this.storageQuota = storageQuota; }
    
    public long getStorageUsed() { return storageUsed; }
    public void setStorageUsed(long storageUsed) { this.storageUsed = storageUsed; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

@Entity
@Table(name = "files")
@EntityListeners(AuditingEntityListener.class)
public class File {
    @Id
    private String id;
    
    private String name;
    private String path;
    private long size;
    private String mimeType;
    private String fileHash;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "parent_folder_id")
    private Folder parentFolder;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "owner_id", nullable = false)
    private User owner;
    
    private int version = 1;
    private boolean isDeleted = false;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public File() {}
    
    public File(String id, String name, String path, long size, User owner) {
        this.id = id;
        this.name = name;
        this.path = path;
        this.size = size;
        this.owner = owner;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getPath() { return path; }
    public void setPath(String path) { this.path = path; }
    
    public long getSize() { return size; }
    public void setSize(long size) { this.size = size; }
    
    public String getMimeType() { return mimeType; }
    public void setMimeType(String mimeType) { this.mimeType = mimeType; }
    
    public String getFileHash() { return fileHash; }
    public void setFileHash(String fileHash) { this.fileHash = fileHash; }
    
    public Folder getParentFolder() { return parentFolder; }
    public void setParentFolder(Folder parentFolder) { this.parentFolder = parentFolder; }
    
    public User getOwner() { return owner; }
    public void setOwner(User owner) { this.owner = owner; }
    
    public int getVersion() { return version; }
    public void setVersion(int version) { this.version = version; }
    
    public boolean isDeleted() { return isDeleted; }
    public void setDeleted(boolean deleted) { isDeleted = deleted; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "file_versions")
@EntityListeners(AuditingEntityListener.class)
public class FileVersion {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "file_id", nullable = false)
    private File file;
    
    private int versionNumber;
    private String storageKey; // S3 key
    private long size;
    private String fileHash;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public FileVersion() {}
    
    public FileVersion(String id, File file, int versionNumber, String storageKey, long size) {
        this.id = id;
        this.file = file;
        this.versionNumber = versionNumber;
        this.storageKey = storageKey;
        this.size = size;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public File getFile() { return file; }
    public void setFile(File file) { this.file = file; }
    
    public int getVersionNumber() { return versionNumber; }
    public void setVersionNumber(int versionNumber) { this.versionNumber = versionNumber; }
    
    public String getStorageKey() { return storageKey; }
    public void setStorageKey(String storageKey) { this.storageKey = storageKey; }
    
    public long getSize() { return size; }
    public void setSize(long size) { this.size = size; }
    
    public String getFileHash() { return fileHash; }
    public void setFileHash(String fileHash) { this.fileHash = fileHash; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

@Entity
@Table(name = "folders")
@EntityListeners(AuditingEntityListener.class)
public class Folder {
    @Id
    private String id;
    
    private String name;
    private String path;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "parent_folder_id")
    private Folder parentFolder;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "owner_id", nullable = false)
    private User owner;
    
    private boolean isDeleted = false;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Folder() {}
    
    public Folder(String id, String name, String path, User owner) {
        this.id = id;
        this.name = name;
        this.path = path;
        this.owner = owner;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getPath() { return path; }
    public void setPath(String path) { this.path = path; }
    
    public Folder getParentFolder() { return parentFolder; }
    public void setParentFolder(Folder parentFolder) { this.parentFolder = parentFolder; }
    
    public User getOwner() { return owner; }
    public void setOwner(User owner) { this.owner = owner; }
    
    public boolean isDeleted() { return isDeleted; }
    public void setDeleted(boolean deleted) { isDeleted = deleted; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "file_shares")
@EntityListeners(AuditingEntityListener.class)
public class FileShare {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "file_id", nullable = false)
    private File file;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "shared_by", nullable = false)
    private User sharedBy;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "shared_with")
    private User sharedWith;
    
    private String permission; // 'read', 'write', 'admin'
    private String shareToken;
    private LocalDateTime expiresAt;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public FileShare() {}
    
    public FileShare(String id, File file, User sharedBy, String permission) {
        this.id = id;
        this.file = file;
        this.sharedBy = sharedBy;
        this.permission = permission;
        this.shareToken = UUID.randomUUID().toString();
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public File getFile() { return file; }
    public void setFile(File file) { this.file = file; }
    
    public User getSharedBy() { return sharedBy; }
    public void setSharedBy(User sharedBy) { this.sharedBy = sharedBy; }
    
    public User getSharedWith() { return sharedWith; }
    public void setSharedWith(User sharedWith) { this.sharedWith = sharedWith; }
    
    public String getPermission() { return permission; }
    public void setPermission(String permission) { this.permission = permission; }
    
    public String getShareToken() { return shareToken; }
    public void setShareToken(String shareToken) { this.shareToken = shareToken; }
    
    public LocalDateTime getExpiresAt() { return expiresAt; }
    public void setExpiresAt(LocalDateTime expiresAt) { this.expiresAt = expiresAt; }
    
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
public interface FileRepository extends JpaRepository<File, String> {
    List<File> findByOwnerIdAndIsDeletedFalse(String ownerId, Pageable pageable);
    List<File> findByParentFolderIdAndIsDeletedFalse(String parentFolderId, Pageable pageable);
    List<File> findByOwnerIdAndPathContainingAndIsDeletedFalse(String ownerId, String path, Pageable pageable);
    
    @Query("SELECT f FROM File f WHERE f.owner.id = :ownerId AND f.name LIKE %:query% AND f.isDeleted = false")
    List<File> searchByOwnerAndName(@Param("ownerId") String ownerId, @Param("query") String query, Pageable pageable);
}

@Repository
public interface FileVersionRepository extends JpaRepository<FileVersion, String> {
    List<FileVersion> findByFileIdOrderByVersionNumberDesc(String fileId);
    Optional<FileVersion> findByFileIdAndVersionNumber(String fileId, int versionNumber);
}

@Repository
public interface FolderRepository extends JpaRepository<Folder, String> {
    List<Folder> findByOwnerIdAndIsDeletedFalse(String ownerId, Pageable pageable);
    List<Folder> findByParentFolderIdAndIsDeletedFalse(String parentFolderId, Pageable pageable);
    Optional<Folder> findByOwnerIdAndPathAndIsDeletedFalse(String ownerId, String path);
}

@Repository
public interface FileShareRepository extends JpaRepository<FileShare, String> {
    List<FileShare> findByFileId(String fileId);
    List<FileShare> findBySharedWithId(String sharedWithId);
    Optional<FileShare> findByShareToken(String shareToken);
}

// Service Classes
@Service
public class FileStorageService {
    
    @Autowired
    private FileRepository fileRepository;
    
    @Autowired
    private FileVersionRepository fileVersionRepository;
    
    @Autowired
    private FolderRepository folderRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private ObjectStorageService objectStorageService;
    
    @Transactional
    public File uploadFile(String userId, String folderPath, MultipartFile file) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        // Check storage quota
        if (user.getStorageUsed() + file.getSize() > user.getStorageQuota()) {
            throw new RuntimeException("Storage quota exceeded");
        }
        
        // Find or create folder
        Folder folder = findOrCreateFolder(userId, folderPath);
        
        // Check if file already exists
        Optional<File> existingFile = fileRepository.findByOwnerIdAndPathAndIsDeletedFalse(userId, folderPath + "/" + file.getOriginalFilename());
        
        File fileEntity;
        if (existingFile.isPresent()) {
            fileEntity = existingFile.get();
            fileEntity.setVersion(fileEntity.getVersion() + 1);
        } else {
            fileEntity = new File();
            fileEntity.setId(UUID.randomUUID().toString());
            fileEntity.setName(file.getOriginalFilename());
            fileEntity.setPath(folderPath + "/" + file.getOriginalFilename());
            fileEntity.setOwner(user);
            fileEntity.setParentFolder(folder);
        }
        
        // Calculate file hash
        String fileHash = calculateFileHash(file);
        fileEntity.setFileHash(fileHash);
        fileEntity.setSize(file.getSize());
        fileEntity.setMimeType(file.getContentType());
        
        // Upload to object storage
        String storageKey = generateStorageKey(userId, fileEntity.getId(), fileEntity.getVersion());
        objectStorageService.uploadFile(storageKey, file);
        
        // Save file version
        FileVersion fileVersion = new FileVersion();
        fileVersion.setId(UUID.randomUUID().toString());
        fileVersion.setFile(fileEntity);
        fileVersion.setVersionNumber(fileEntity.getVersion());
        fileVersion.setStorageKey(storageKey);
        fileVersion.setSize(file.getSize());
        fileVersion.setFileHash(fileHash);
        
        // Save entities
        File savedFile = fileRepository.save(fileEntity);
        fileVersionRepository.save(fileVersion);
        
        // Update user storage usage
        user.setStorageUsed(user.getStorageUsed() + file.getSize());
        userRepository.save(user);
        
        return savedFile;
    }
    
    public InputStream downloadFile(String userId, String fileId, Integer version) {
        File file = fileRepository.findById(fileId)
            .orElseThrow(() -> new RuntimeException("File not found"));
        
        // Check permissions
        if (!file.getOwner().getId().equals(userId)) {
            throw new RuntimeException("Access denied");
        }
        
        // Get file version
        FileVersion fileVersion;
        if (version != null) {
            fileVersion = fileVersionRepository.findByFileIdAndVersionNumber(fileId, version)
                .orElseThrow(() -> new RuntimeException("File version not found"));
        } else {
            List<FileVersion> versions = fileVersionRepository.findByFileIdOrderByVersionNumberDesc(fileId);
            if (versions.isEmpty()) {
                throw new RuntimeException("File version not found");
            }
            fileVersion = versions.get(0);
        }
        
        return objectStorageService.downloadFile(fileVersion.getStorageKey());
    }
    
    public List<File> searchFiles(String userId, String query, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return fileRepository.searchByOwnerAndName(userId, query, pageable);
    }
    
    public List<File> getFilesInFolder(String userId, String folderPath, int limit, int offset) {
        Folder folder = folderRepository.findByOwnerIdAndPathAndIsDeletedFalse(userId, folderPath)
            .orElseThrow(() -> new RuntimeException("Folder not found"));
        
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return fileRepository.findByParentFolderIdAndIsDeletedFalse(folder.getId(), pageable);
    }
    
    public List<FileVersion> getFileVersions(String userId, String fileId) {
        File file = fileRepository.findById(fileId)
            .orElseThrow(() -> new RuntimeException("File not found"));
        
        if (!file.getOwner().getId().equals(userId)) {
            throw new RuntimeException("Access denied");
        }
        
        return fileVersionRepository.findByFileIdOrderByVersionNumberDesc(fileId);
    }
    
    @Transactional
    public void deleteFile(String userId, String fileId) {
        File file = fileRepository.findById(fileId)
            .orElseThrow(() -> new RuntimeException("File not found"));
        
        if (!file.getOwner().getId().equals(userId)) {
            throw new RuntimeException("Access denied");
        }
        
        file.setDeleted(true);
        fileRepository.save(file);
        
        // Update user storage usage
        User user = file.getOwner();
        user.setStorageUsed(user.getStorageUsed() - file.getSize());
        userRepository.save(user);
    }
    
    private Folder findOrCreateFolder(String userId, String folderPath) {
        String[] pathParts = folderPath.split("/");
        String currentPath = "";
        Folder parentFolder = null;
        
        for (String part : pathParts) {
            if (part.isEmpty()) continue;
            
            currentPath += (currentPath.isEmpty() ? "" : "/") + part;
            
            Optional<Folder> existingFolder = folderRepository.findByOwnerIdAndPathAndIsDeletedFalse(userId, currentPath);
            if (existingFolder.isPresent()) {
                parentFolder = existingFolder.get();
            } else {
                Folder newFolder = new Folder();
                newFolder.setId(UUID.randomUUID().toString());
                newFolder.setName(part);
                newFolder.setPath(currentPath);
                newFolder.setParentFolder(parentFolder);
                newFolder.setOwner(userRepository.findById(userId).orElse(null));
                
                parentFolder = folderRepository.save(newFolder);
            }
        }
        
        return parentFolder;
    }
    
    private String calculateFileHash(MultipartFile file) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(file.getBytes());
            StringBuilder hexString = new StringBuilder();
            
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) {
                    hexString.append('0');
                }
                hexString.append(hex);
            }
            
            return hexString.toString();
        } catch (Exception e) {
            throw new RuntimeException("Error calculating file hash", e);
        }
    }
    
    private String generateStorageKey(String userId, String fileId, int version) {
        return userId + "/" + fileId + "/v" + version;
    }
}

@Service
public class FileSharingService {
    
    @Autowired
    private FileShareRepository fileShareRepository;
    
    @Autowired
    private FileRepository fileRepository;
    
    @Autowired
    private UserRepository userRepository;
    
    public FileShare shareFile(String userId, String fileId, String sharedWithUserId, String permission) {
        File file = fileRepository.findById(fileId)
            .orElseThrow(() -> new RuntimeException("File not found"));
        
        if (!file.getOwner().getId().equals(userId)) {
            throw new RuntimeException("Access denied");
        }
        
        User sharedWith = null;
        if (sharedWithUserId != null) {
            sharedWith = userRepository.findById(sharedWithUserId)
                .orElseThrow(() -> new RuntimeException("User not found"));
        }
        
        FileShare share = new FileShare();
        share.setId(UUID.randomUUID().toString());
        share.setFile(file);
        share.setSharedBy(file.getOwner());
        share.setSharedWith(sharedWith);
        share.setPermission(permission);
        
        return fileShareRepository.save(share);
    }
    
    public List<FileShare> getSharedFiles(String userId) {
        return fileShareRepository.findBySharedWithId(userId);
    }
    
    public FileShare getSharedFileByToken(String shareToken) {
        return fileShareRepository.findByShareToken(shareToken)
            .orElseThrow(() -> new RuntimeException("Share not found"));
    }
    
    public void revokeShare(String userId, String shareId) {
        FileShare share = fileShareRepository.findById(shareId)
            .orElseThrow(() -> new RuntimeException("Share not found"));
        
        if (!share.getSharedBy().getId().equals(userId)) {
            throw new RuntimeException("Access denied");
        }
        
        fileShareRepository.delete(share);
    }
}

// Mock Object Storage Service
@Service
public class ObjectStorageService {
    
    private final Map<String, byte[]> storage = new ConcurrentHashMap<>();
    
    public void uploadFile(String storageKey, MultipartFile file) {
        try {
            storage.put(storageKey, file.getBytes());
        } catch (Exception e) {
            throw new RuntimeException("Error uploading file", e);
        }
    }
    
    public InputStream downloadFile(String storageKey) {
        byte[] data = storage.get(storageKey);
        if (data == null) {
            throw new RuntimeException("File not found");
        }
        return new java.io.ByteArrayInputStream(data);
    }
    
    public void deleteFile(String storageKey) {
        storage.remove(storageKey);
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class FileStorageController {
    
    @Autowired
    private FileStorageService fileStorageService;
    
    @Autowired
    private FileSharingService fileSharingService;
    
    @PostMapping("/files/upload")
    public File uploadFile(
            @RequestParam String userId,
            @RequestParam String folderPath,
            @RequestParam("file") MultipartFile file) {
        
        return fileStorageService.uploadFile(userId, folderPath, file);
    }
    
    @GetMapping("/files/{fileId}/download")
    public ResponseEntity<byte[]> downloadFile(
            @PathVariable String fileId,
            @RequestParam String userId,
            @RequestParam(required = false) Integer version) {
        
        try {
            InputStream inputStream = fileStorageService.downloadFile(userId, fileId, version);
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer)) != -1) {
                outputStream.write(buffer, 0, bytesRead);
            }
            
            byte[] fileData = outputStream.toByteArray();
            
            return ResponseEntity.ok()
                .header("Content-Disposition", "attachment")
                .body(fileData);
                
        } catch (Exception e) {
            return ResponseEntity.notFound().build();
        }
    }
    
    @GetMapping("/files/search")
    public List<File> searchFiles(
            @RequestParam String userId,
            @RequestParam String q,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return fileStorageService.searchFiles(userId, q, limit, offset);
    }
    
    @GetMapping("/files/{fileId}/versions")
    public List<FileVersion> getFileVersions(
            @PathVariable String fileId,
            @RequestParam String userId) {
        
        return fileStorageService.getFileVersions(userId, fileId);
    }
    
    @PostMapping("/files/{fileId}/share")
    public FileShare shareFile(
            @PathVariable String fileId,
            @RequestParam String userId,
            @RequestParam(required = false) String sharedWithUserId,
            @RequestParam String permission) {
        
        return fileSharingService.shareFile(userId, fileId, sharedWithUserId, permission);
    }
    
    @GetMapping("/files/shared")
    public List<FileShare> getSharedFiles(@RequestParam String userId) {
        return fileSharingService.getSharedFiles(userId);
    }
    
    @GetMapping("/files/shared/{shareToken}")
    public FileShare getSharedFileByToken(@PathVariable String shareToken) {
        return fileSharingService.getSharedFileByToken(shareToken);
    }
    
    @DeleteMapping("/files/{fileId}")
    public void deleteFile(@PathVariable String fileId, @RequestParam String userId) {
        fileStorageService.deleteFile(userId, fileId);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class FileStorageApplication {
    public static void main(String[] args) {
        SpringApplication.run(FileStorageApplication.class, args);
    }
}
```

## Scalability Considerations

### Storage Scaling
- **Object Storage**: Use distributed object storage (S3, GCS)
- **CDN**: Cache frequently accessed files globally
- **Sharding**: Distribute files across multiple storage nodes

### Performance Optimization
- **Chunked Upload**: Support resumable uploads for large files
- **Compression**: Compress files to save storage space
- **Deduplication**: Store identical files only once

### High Availability
- **Replication**: Replicate files across multiple regions
- **Backup**: Regular backups to prevent data loss
- **Monitoring**: Track storage usage and performance

## Capacity Planning

### Assumptions
- 100M users
- 1B files
- Average file size: 10MB
- 10TB total storage

### Storage
- Files: 1B * 10MB = 10PB
- Metadata: 1B * 1KB = 1TB
- Total: ~10PB

### Bandwidth
- Upload: 1M files/day * 10MB = 100TB/day
- Download: 10M files/day * 10MB = 1PB/day
- Total: ~1PB/day

### Servers
- API servers: 100+ instances
- Storage nodes: 1000+ instances
- Database: 1 master + 20 read replicas
- CDN: Global edge locations
