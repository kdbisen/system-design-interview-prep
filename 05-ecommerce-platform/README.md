# 5. E-commerce Platform (Amazon/eBay)

## Problem Statement

Design an e-commerce platform like Amazon or eBay that supports:
- Product catalog and search
- Shopping cart and checkout
- Payment processing
- Order management
- Inventory tracking
- User reviews and ratings

## Requirements

### Functional Requirements
- Product catalog with categories and search
- User registration and authentication
- Shopping cart management
- Secure payment processing
- Order placement and tracking
- Inventory management
- Product reviews and ratings
- Seller marketplace functionality
- Recommendation engine

### Non-Functional Requirements
- High availability (99.9%)
- Scalable to 100M users
- Support 1M transactions per day
- Low latency (< 200ms for product search)
- Secure payment processing
- Real-time inventory updates

## High-Level Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Mobile    │    │   Web       │    │   Admin     │
│   Client    │    │   Client    │    │   Panel     │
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
│  Product     │  │  Order      │  │  Payment    │
│  Service     │  │  Service    │  │  Service    │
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
│  Product     │  │  Order          │  │  Payment     │
│  Database    │  │  Database       │  │  Gateway     │
│  (PostgreSQL)│  │  (PostgreSQL)   │  │  (Stripe)    │
└──────────────┘  └─────────────────┘  └──────────────┘
```

## Low-Level Design

### Components

1. **Product Service**: Manage product catalog and search
2. **Order Service**: Handle order placement and tracking
3. **Payment Service**: Process payments securely
4. **Inventory Service**: Track stock levels
5. **User Service**: Manage user accounts and authentication
6. **Recommendation Service**: Suggest products to users

### Database Schema

```sql
-- Users table
CREATE TABLE users (
    id UUID PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    phone VARCHAR(20),
    user_type VARCHAR(20) DEFAULT 'customer', -- 'customer', 'seller', 'admin'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_username (username),
    INDEX idx_email (email),
    INDEX idx_user_type (user_type)
);

-- Categories table
CREATE TABLE categories (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    description TEXT,
    parent_id UUID REFERENCES categories(id),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_parent_id (parent_id)
);

-- Products table
CREATE TABLE products (
    id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    description TEXT,
    price DECIMAL(10,2) NOT NULL,
    category_id UUID NOT NULL REFERENCES categories(id),
    seller_id UUID NOT NULL REFERENCES users(id),
    sku VARCHAR(100) UNIQUE NOT NULL,
    weight DECIMAL(8,2),
    dimensions JSON, -- {length, width, height}
    images JSON, -- array of image URLs
    status VARCHAR(20) DEFAULT 'active', -- 'active', 'inactive', 'discontinued'
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_category_id (category_id),
    INDEX idx_seller_id (seller_id),
    INDEX idx_sku (sku),
    INDEX idx_status (status),
    INDEX idx_price (price)
);

-- Product inventory
CREATE TABLE product_inventory (
    product_id UUID PRIMARY KEY REFERENCES products(id),
    quantity_available INT NOT NULL DEFAULT 0,
    quantity_reserved INT NOT NULL DEFAULT 0,
    reorder_level INT DEFAULT 10,
    last_restocked TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Shopping cart
CREATE TABLE cart_items (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    product_id UUID NOT NULL REFERENCES products(id),
    quantity INT NOT NULL DEFAULT 1,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_user_product (user_id, product_id),
    INDEX idx_user_id (user_id)
);

-- Orders table
CREATE TABLE orders (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    order_number VARCHAR(20) UNIQUE NOT NULL,
    status VARCHAR(20) DEFAULT 'pending', -- 'pending', 'confirmed', 'shipped', 'delivered', 'cancelled'
    total_amount DECIMAL(10,2) NOT NULL,
    shipping_address JSON NOT NULL,
    billing_address JSON NOT NULL,
    payment_status VARCHAR(20) DEFAULT 'pending', -- 'pending', 'paid', 'failed', 'refunded'
    payment_method VARCHAR(50),
    payment_transaction_id VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_order_number (order_number),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
);

-- Order items
CREATE TABLE order_items (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    product_id UUID NOT NULL REFERENCES products(id),
    quantity INT NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    INDEX idx_order_id (order_id),
    INDEX idx_product_id (product_id)
);

-- Product reviews
CREATE TABLE product_reviews (
    id UUID PRIMARY KEY,
    product_id UUID NOT NULL REFERENCES products(id),
    user_id UUID NOT NULL REFERENCES users(id),
    rating INT NOT NULL CHECK (rating >= 1 AND rating <= 5),
    title VARCHAR(200),
    content TEXT,
    is_verified_purchase BOOLEAN DEFAULT false,
    helpful_count INT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY unique_user_product_review (user_id, product_id),
    INDEX idx_product_id (product_id),
    INDEX idx_rating (rating),
    INDEX idx_created_at (created_at)
);

-- User addresses
CREATE TABLE user_addresses (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id),
    address_type VARCHAR(20) NOT NULL, -- 'shipping', 'billing'
    street_address VARCHAR(200) NOT NULL,
    city VARCHAR(50) NOT NULL,
    state VARCHAR(50) NOT NULL,
    postal_code VARCHAR(20) NOT NULL,
    country VARCHAR(50) NOT NULL,
    is_default BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_address_type (address_type)
);
```

### API Design

```http
# Product search
GET /api/v1/products/search?q=laptop&category=electronics&min_price=500&max_price=2000&limit=20&offset=0
Response:
{
    "products": [
        {
            "id": "prod-123",
            "name": "MacBook Pro 16-inch",
            "description": "Apple MacBook Pro with M2 chip",
            "price": 2499.99,
            "category": "Electronics > Laptops",
            "seller": {
                "id": "seller-456",
                "name": "Apple Store"
            },
            "images": ["https://example.com/macbook1.jpg"],
            "rating": 4.8,
            "review_count": 1250,
            "in_stock": true
        }
    ],
    "total_count": 150,
    "has_more": true
}

# Add to cart
POST /api/v1/cart/items
{
    "product_id": "prod-123",
    "quantity": 2
}

# Get cart
GET /api/v1/cart
Response:
{
    "items": [
        {
            "id": "cart-item-123",
            "product": {
                "id": "prod-123",
                "name": "MacBook Pro 16-inch",
                "price": 2499.99,
                "image": "https://example.com/macbook1.jpg"
            },
            "quantity": 2,
            "subtotal": 4999.98
        }
    ],
    "total_amount": 4999.98,
    "item_count": 2
}

# Create order
POST /api/v1/orders
{
    "shipping_address": {
        "street_address": "123 Main St",
        "city": "San Francisco",
        "state": "CA",
        "postal_code": "94105",
        "country": "USA"
    },
    "payment_method": "credit_card",
    "payment_token": "tok_123456789"
}

# Get order details
GET /api/v1/orders/{orderId}
Response:
{
    "id": "order-123",
    "order_number": "ORD-2024-001",
    "status": "confirmed",
    "total_amount": 4999.98,
    "items": [...],
    "shipping_address": {...},
    "payment_status": "paid",
    "created_at": "2024-01-01T12:00:00Z",
    "estimated_delivery": "2024-01-05T12:00:00Z"
}
```

## Implementation

### E-commerce Service

```java
package com.ecommerce.platform;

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
import org.springframework.transaction.annotation.Transactional;

import javax.persistence.*;
import java.io.Serializable;
import java.util.*;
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
    
    @Column(nullable = false)
    private String passwordHash;
    
    private String firstName;
    private String lastName;
    private String phone;
    private String userType = "customer";
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public User() {}
    
    public User(String id, String username, String email, String passwordHash) {
        this.id = id;
        this.username = username;
        this.email = email;
        this.passwordHash = passwordHash;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    
    public String getPasswordHash() { return passwordHash; }
    public void setPasswordHash(String passwordHash) { this.passwordHash = passwordHash; }
    
    public String getFirstName() { return firstName; }
    public void setFirstName(String firstName) { this.firstName = firstName; }
    
    public String getLastName() { return lastName; }
    public void setLastName(String lastName) { this.lastName = lastName; }
    
    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }
    
    public String getUserType() { return userType; }
    public void setUserType(String userType) { this.userType = userType; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "categories")
@EntityListeners(AuditingEntityListener.class)
public class Category {
    @Id
    private String id;
    
    private String name;
    private String description;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "parent_id")
    private Category parent;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    // Constructors, getters, setters
    public Category() {}
    
    public Category(String id, String name) {
        this.id = id;
        this.name = name;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    
    public Category getParent() { return parent; }
    public void setParent(Category parent) { this.parent = parent; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}

@Entity
@Table(name = "products")
@EntityListeners(AuditingEntityListener.class)
public class Product {
    @Id
    private String id;
    
    private String name;
    private String description;
    private BigDecimal price;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "category_id", nullable = false)
    private Category category;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "seller_id", nullable = false)
    private User seller;
    
    @Column(unique = true, nullable = false)
    private String sku;
    
    private BigDecimal weight;
    private String dimensions; // JSON string
    private String images; // JSON string
    private String status = "active";
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Product() {}
    
    public Product(String id, String name, BigDecimal price, Category category, User seller, String sku) {
        this.id = id;
        this.name = name;
        this.price = price;
        this.category = category;
        this.seller = seller;
        this.sku = sku;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    
    public Category getCategory() { return category; }
    public void setCategory(Category category) { this.category = category; }
    
    public User getSeller() { return seller; }
    public void setSeller(User seller) { this.seller = seller; }
    
    public String getSku() { return sku; }
    public void setSku(String sku) { this.sku = sku; }
    
    public BigDecimal getWeight() { return weight; }
    public void setWeight(BigDecimal weight) { this.weight = weight; }
    
    public String getDimensions() { return dimensions; }
    public void setDimensions(String dimensions) { this.dimensions = dimensions; }
    
    public String getImages() { return images; }
    public void setImages(String images) { this.images = images; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "product_inventory")
@EntityListeners(AuditingEntityListener.class)
public class ProductInventory {
    @Id
    private String productId;
    
    private int quantityAvailable = 0;
    private int quantityReserved = 0;
    private int reorderLevel = 10;
    private LocalDateTime lastRestocked;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public ProductInventory() {}
    
    public ProductInventory(String productId, int quantityAvailable) {
        this.productId = productId;
        this.quantityAvailable = quantityAvailable;
    }
    
    // Getters and setters
    public String getProductId() { return productId; }
    public void setProductId(String productId) { this.productId = productId; }
    
    public int getQuantityAvailable() { return quantityAvailable; }
    public void setQuantityAvailable(int quantityAvailable) { this.quantityAvailable = quantityAvailable; }
    
    public int getQuantityReserved() { return quantityReserved; }
    public void setQuantityReserved(int quantityReserved) { this.quantityReserved = quantityReserved; }
    
    public int getReorderLevel() { return reorderLevel; }
    public void setReorderLevel(int reorderLevel) { this.reorderLevel = reorderLevel; }
    
    public LocalDateTime getLastRestocked() { return lastRestocked; }
    public void setLastRestocked(LocalDateTime lastRestocked) { this.lastRestocked = lastRestocked; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "cart_items")
@EntityListeners(AuditingEntityListener.class)
public class CartItem {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "product_id", nullable = false)
    private Product product;
    
    private int quantity = 1;
    
    @CreatedDate
    private LocalDateTime addedAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public CartItem() {}
    
    public CartItem(String id, User user, Product product, int quantity) {
        this.id = id;
        this.user = user;
        this.product = product;
        this.quantity = quantity;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public Product getProduct() { return product; }
    public void setProduct(Product product) { this.product = product; }
    
    public int getQuantity() { return quantity; }
    public void setQuantity(int quantity) { this.quantity = quantity; }
    
    public LocalDateTime getAddedAt() { return addedAt; }
    public void setAddedAt(LocalDateTime addedAt) { this.addedAt = addedAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "orders")
@EntityListeners(AuditingEntityListener.class)
public class Order {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "user_id", nullable = false)
    private User user;
    
    @Column(unique = true, nullable = false)
    private String orderNumber;
    
    private String status = "pending";
    private BigDecimal totalAmount;
    private String shippingAddress; // JSON string
    private String billingAddress; // JSON string
    private String paymentStatus = "pending";
    private String paymentMethod;
    private String paymentTransactionId;
    
    @CreatedDate
    private LocalDateTime createdAt;
    
    @LastModifiedDate
    private LocalDateTime updatedAt;
    
    // Constructors, getters, setters
    public Order() {}
    
    public Order(String id, User user, String orderNumber, BigDecimal totalAmount) {
        this.id = id;
        this.user = user;
        this.orderNumber = orderNumber;
        this.totalAmount = totalAmount;
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public User getUser() { return user; }
    public void setUser(User user) { this.user = user; }
    
    public String getOrderNumber() { return orderNumber; }
    public void setOrderNumber(String orderNumber) { this.orderNumber = orderNumber; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public BigDecimal getTotalAmount() { return totalAmount; }
    public void setTotalAmount(BigDecimal totalAmount) { this.totalAmount = totalAmount; }
    
    public String getShippingAddress() { return shippingAddress; }
    public void setShippingAddress(String shippingAddress) { this.shippingAddress = shippingAddress; }
    
    public String getBillingAddress() { return billingAddress; }
    public void setBillingAddress(String billingAddress) { this.billingAddress = billingAddress; }
    
    public String getPaymentStatus() { return paymentStatus; }
    public void setPaymentStatus(String paymentStatus) { this.paymentStatus = paymentStatus; }
    
    public String getPaymentMethod() { return paymentMethod; }
    public void setPaymentMethod(String paymentMethod) { this.paymentMethod = paymentMethod; }
    
    public String getPaymentTransactionId() { return paymentTransactionId; }
    public void setPaymentTransactionId(String paymentTransactionId) { this.paymentTransactionId = paymentTransactionId; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}

@Entity
@Table(name = "order_items")
public class OrderItem {
    @Id
    private String id;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "order_id", nullable = false)
    private Order order;
    
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "product_id", nullable = false)
    private Product product;
    
    private int quantity;
    private BigDecimal unitPrice;
    private BigDecimal totalPrice;
    
    // Constructors, getters, setters
    public OrderItem() {}
    
    public OrderItem(String id, Order order, Product product, int quantity, BigDecimal unitPrice) {
        this.id = id;
        this.order = order;
        this.product = product;
        this.quantity = quantity;
        this.unitPrice = unitPrice;
        this.totalPrice = unitPrice.multiply(BigDecimal.valueOf(quantity));
    }
    
    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public Order getOrder() { return order; }
    public void setOrder(Order order) { this.order = order; }
    
    public Product getProduct() { return product; }
    public void setProduct(Product product) { this.product = product; }
    
    public int getQuantity() { return quantity; }
    public void setQuantity(int quantity) { this.quantity = quantity; }
    
    public BigDecimal getUnitPrice() { return unitPrice; }
    public void setUnitPrice(BigDecimal unitPrice) { this.unitPrice = unitPrice; }
    
    public BigDecimal getTotalPrice() { return totalPrice; }
    public void setTotalPrice(BigDecimal totalPrice) { this.totalPrice = totalPrice; }
}

// Repository Interfaces
@Repository
public interface UserRepository extends JpaRepository<User, String> {
    Optional<User> findByUsername(String username);
    Optional<User> findByEmail(String email);
}

@Repository
public interface CategoryRepository extends JpaRepository<Category, String> {
    List<Category> findByParentIdIsNull();
    List<Category> findByParentId(String parentId);
}

@Repository
public interface ProductRepository extends JpaRepository<Product, String> {
    List<Product> findByCategoryIdOrderByCreatedAtDesc(String categoryId, Pageable pageable);
    List<Product> findBySellerIdOrderByCreatedAtDesc(String sellerId, Pageable pageable);
    List<Product> findByStatusOrderByCreatedAtDesc(String status, Pageable pageable);
    
    @Query("SELECT p FROM Product p WHERE p.name LIKE %:query% OR p.description LIKE %:query% ORDER BY p.createdAt DESC")
    List<Product> searchProducts(@Param("query") String query, Pageable pageable);
    
    @Query("SELECT p FROM Product p WHERE p.price BETWEEN :minPrice AND :maxPrice ORDER BY p.createdAt DESC")
    List<Product> findByPriceRange(@Param("minPrice") BigDecimal minPrice, @Param("maxPrice") BigDecimal maxPrice, Pageable pageable);
}

@Repository
public interface ProductInventoryRepository extends JpaRepository<ProductInventory, String> {
    Optional<ProductInventory> findByProductId(String productId);
}

@Repository
public interface CartItemRepository extends JpaRepository<CartItem, String> {
    List<CartItem> findByUserId(String userId);
    Optional<CartItem> findByUserIdAndProductId(String userId, String productId);
    void deleteByUserId(String userId);
}

@Repository
public interface OrderRepository extends JpaRepository<Order, String> {
    List<Order> findByUserIdOrderByCreatedAtDesc(String userId, Pageable pageable);
    Optional<Order> findByOrderNumber(String orderNumber);
}

@Repository
public interface OrderItemRepository extends JpaRepository<OrderItem, String> {
    List<OrderItem> findByOrderId(String orderId);
}

// Service Classes
@Service
public class ProductService {
    
    @Autowired
    private ProductRepository productRepository;
    
    @Autowired
    private ProductInventoryRepository inventoryRepository;
    
    @Autowired
    private CategoryRepository categoryRepository;
    
    public List<Product> searchProducts(String query, BigDecimal minPrice, BigDecimal maxPrice, 
                                     String categoryId, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        
        if (query != null && !query.isEmpty()) {
            return productRepository.searchProducts(query, pageable);
        } else if (minPrice != null && maxPrice != null) {
            return productRepository.findByPriceRange(minPrice, maxPrice, pageable);
        } else if (categoryId != null) {
            return productRepository.findByCategoryIdOrderByCreatedAtDesc(categoryId, pageable);
        } else {
            return productRepository.findByStatusOrderByCreatedAtDesc("active", pageable);
        }
    }
    
    public Product getProduct(String productId) {
        return productRepository.findById(productId)
            .orElseThrow(() -> new RuntimeException("Product not found"));
    }
    
    public boolean isProductInStock(String productId, int quantity) {
        Optional<ProductInventory> inventory = inventoryRepository.findByProductId(productId);
        return inventory.isPresent() && inventory.get().getQuantityAvailable() >= quantity;
    }
    
    public void reserveInventory(String productId, int quantity) {
        ProductInventory inventory = inventoryRepository.findByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Product inventory not found"));
        
        if (inventory.getQuantityAvailable() < quantity) {
            throw new RuntimeException("Insufficient inventory");
        }
        
        inventory.setQuantityAvailable(inventory.getQuantityAvailable() - quantity);
        inventory.setQuantityReserved(inventory.getQuantityReserved() + quantity);
        inventoryRepository.save(inventory);
    }
    
    public void releaseInventory(String productId, int quantity) {
        ProductInventory inventory = inventoryRepository.findByProductId(productId)
            .orElseThrow(() -> new RuntimeException("Product inventory not found"));
        
        inventory.setQuantityAvailable(inventory.getQuantityAvailable() + quantity);
        inventory.setQuantityReserved(inventory.getQuantityReserved() - quantity);
        inventoryRepository.save(inventory);
    }
}

@Service
public class CartService {
    
    @Autowired
    private CartItemRepository cartItemRepository;
    
    @Autowired
    private ProductService productService;
    
    @Autowired
    private UserRepository userRepository;
    
    public void addToCart(String userId, String productId, int quantity) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        Product product = productService.getProduct(productId);
        
        if (!productService.isProductInStock(productId, quantity)) {
            throw new RuntimeException("Product not in stock");
        }
        
        Optional<CartItem> existingItem = cartItemRepository.findByUserIdAndProductId(userId, productId);
        
        if (existingItem.isPresent()) {
            CartItem item = existingItem.get();
            item.setQuantity(item.getQuantity() + quantity);
            cartItemRepository.save(item);
        } else {
            CartItem newItem = new CartItem();
            newItem.setId(UUID.randomUUID().toString());
            newItem.setUser(user);
            newItem.setProduct(product);
            newItem.setQuantity(quantity);
            cartItemRepository.save(newItem);
        }
    }
    
    public List<CartItem> getCartItems(String userId) {
        return cartItemRepository.findByUserId(userId);
    }
    
    public void removeFromCart(String userId, String productId) {
        Optional<CartItem> item = cartItemRepository.findByUserIdAndProductId(userId, productId);
        if (item.isPresent()) {
            cartItemRepository.delete(item.get());
        }
    }
    
    public void updateCartItemQuantity(String userId, String productId, int quantity) {
        Optional<CartItem> item = cartItemRepository.findByUserIdAndProductId(userId, productId);
        if (item.isPresent()) {
            CartItem cartItem = item.get();
            cartItem.setQuantity(quantity);
            cartItemRepository.save(cartItem);
        }
    }
    
    public void clearCart(String userId) {
        cartItemRepository.deleteByUserId(userId);
    }
    
    public BigDecimal getCartTotal(String userId) {
        List<CartItem> items = getCartItems(userId);
        return items.stream()
            .map(item -> item.getProduct().getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
            .reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}

@Service
@Transactional
public class OrderService {
    
    @Autowired
    private OrderRepository orderRepository;
    
    @Autowired
    private OrderItemRepository orderItemRepository;
    
    @Autowired
    private CartService cartService;
    
    @Autowired
    private ProductService productService;
    
    @Autowired
    private UserRepository userRepository;
    
    public Order createOrder(String userId, String shippingAddress, String billingAddress, 
                            String paymentMethod, String paymentToken) {
        User user = userRepository.findById(userId)
            .orElseThrow(() -> new RuntimeException("User not found"));
        
        List<CartItem> cartItems = cartService.getCartItems(userId);
        if (cartItems.isEmpty()) {
            throw new RuntimeException("Cart is empty");
        }
        
        // Create order
        Order order = new Order();
        order.setId(UUID.randomUUID().toString());
        order.setUser(user);
        order.setOrderNumber(generateOrderNumber());
        order.setShippingAddress(shippingAddress);
        order.setBillingAddress(billingAddress);
        order.setPaymentMethod(paymentMethod);
        
        // Calculate total and create order items
        BigDecimal totalAmount = BigDecimal.ZERO;
        List<OrderItem> orderItems = new ArrayList<>();
        
        for (CartItem cartItem : cartItems) {
            // Reserve inventory
            productService.reserveInventory(cartItem.getProduct().getId(), cartItem.getQuantity());
            
            // Create order item
            OrderItem orderItem = new OrderItem();
            orderItem.setId(UUID.randomUUID().toString());
            orderItem.setOrder(order);
            orderItem.setProduct(cartItem.getProduct());
            orderItem.setQuantity(cartItem.getQuantity());
            orderItem.setUnitPrice(cartItem.getProduct().getPrice());
            orderItem.setTotalPrice(cartItem.getProduct().getPrice().multiply(BigDecimal.valueOf(cartItem.getQuantity())));
            
            orderItems.add(orderItem);
            totalAmount = totalAmount.add(orderItem.getTotalPrice());
        }
        
        order.setTotalAmount(totalAmount);
        Order savedOrder = orderRepository.save(order);
        
        // Save order items
        orderItemRepository.saveAll(orderItems);
        
        // Process payment (simplified)
        boolean paymentSuccess = processPayment(paymentToken, totalAmount);
        if (paymentSuccess) {
            order.setPaymentStatus("paid");
            order.setStatus("confirmed");
            order.setPaymentTransactionId(UUID.randomUUID().toString());
        } else {
            order.setPaymentStatus("failed");
            order.setStatus("cancelled");
            
            // Release reserved inventory
            for (CartItem cartItem : cartItems) {
                productService.releaseInventory(cartItem.getProduct().getId(), cartItem.getQuantity());
            }
        }
        
        orderRepository.save(order);
        
        // Clear cart
        cartService.clearCart(userId);
        
        return savedOrder;
    }
    
    public Order getOrder(String orderId) {
        return orderRepository.findById(orderId)
            .orElseThrow(() -> new RuntimeException("Order not found"));
    }
    
    public List<Order> getUserOrders(String userId, int limit, int offset) {
        Pageable pageable = PageRequest.of(offset / limit, limit);
        return orderRepository.findByUserIdOrderByCreatedAtDesc(userId, pageable);
    }
    
    public List<OrderItem> getOrderItems(String orderId) {
        return orderItemRepository.findByOrderId(orderId);
    }
    
    private String generateOrderNumber() {
        return "ORD-" + System.currentTimeMillis();
    }
    
    private boolean processPayment(String paymentToken, BigDecimal amount) {
        // Simplified payment processing
        // In real implementation, integrate with payment gateway (Stripe, PayPal, etc.)
        return true; // Assume payment always succeeds for demo
    }
}

// REST Controller
@RestController
@RequestMapping("/api/v1")
public class EcommerceController {
    
    @Autowired
    private ProductService productService;
    
    @Autowired
    private CartService cartService;
    
    @Autowired
    private OrderService orderService;
    
    @GetMapping("/products/search")
    public Map<String, Object> searchProducts(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) BigDecimal min_price,
            @RequestParam(required = false) BigDecimal max_price,
            @RequestParam(required = false) String category,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        List<Product> products = productService.searchProducts(q, min_price, max_price, category, limit, offset);
        
        Map<String, Object> response = new HashMap<>();
        response.put("products", products);
        response.put("total_count", products.size());
        response.put("has_more", products.size() == limit);
        
        return response;
    }
    
    @GetMapping("/products/{productId}")
    public Product getProduct(@PathVariable String productId) {
        return productService.getProduct(productId);
    }
    
    @PostMapping("/cart/items")
    public void addToCart(@RequestBody Map<String, Object> request) {
        String userId = (String) request.get("userId");
        String productId = (String) request.get("product_id");
        int quantity = (Integer) request.get("quantity");
        
        cartService.addToCart(userId, productId, quantity);
    }
    
    @GetMapping("/cart")
    public Map<String, Object> getCart(@RequestParam String userId) {
        List<CartItem> items = cartService.getCartItems(userId);
        BigDecimal totalAmount = cartService.getCartTotal(userId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("items", items);
        response.put("total_amount", totalAmount);
        response.put("item_count", items.size());
        
        return response;
    }
    
    @PostMapping("/orders")
    public Order createOrder(@RequestBody Map<String, Object> request) {
        String userId = (String) request.get("userId");
        String shippingAddress = (String) request.get("shipping_address");
        String billingAddress = (String) request.get("billing_address");
        String paymentMethod = (String) request.get("payment_method");
        String paymentToken = (String) request.get("payment_token");
        
        return orderService.createOrder(userId, shippingAddress, billingAddress, paymentMethod, paymentToken);
    }
    
    @GetMapping("/orders/{orderId}")
    public Map<String, Object> getOrder(@PathVariable String orderId) {
        Order order = orderService.getOrder(orderId);
        List<OrderItem> items = orderService.getOrderItems(orderId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("order", order);
        response.put("items", items);
        
        return response;
    }
    
    @GetMapping("/users/{userId}/orders")
    public List<Order> getUserOrders(
            @PathVariable String userId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        
        return orderService.getUserOrders(userId, limit, offset);
    }
}

// Main Application
@SpringBootApplication
@EnableJpaAuditing
public class EcommerceApplication {
    public static void main(String[] args) {
        SpringApplication.run(EcommerceApplication.class, args);
    }
}
```

## Scalability Considerations

### Database Scaling
- **Read Replicas**: Use read replicas for product search
- **Sharding**: Shard orders by user_id
- **Caching**: Cache popular products and categories

### Performance Optimizations
- **Search Engine**: Use Elasticsearch for product search
- **CDN**: Cache product images globally
- **Inventory Management**: Use Redis for real-time inventory tracking

### Payment Processing
- **PCI Compliance**: Ensure secure payment handling
- **Payment Gateway**: Integrate with multiple payment providers
- **Fraud Detection**: Implement fraud prevention measures

## Capacity Planning

### Assumptions
- 100M users
- 1M transactions per day
- 10M products in catalog
- Average order value: $50

### Storage
- Product data: 10M * 1KB = 10GB
- Order data: 1M * 0.5KB = 500MB per day
- User data: 100M * 0.5KB = 50GB
- Total: ~50GB + 500MB per day

### Bandwidth
- Product images: 1M * 100KB = 100GB per day
- API requests: 100M * 1KB = 100GB per day
- Total: ~200GB per day

### Servers
- Web servers: 50-100 instances
- Database: 1 master + 5 read replicas
- Search: 3 Elasticsearch nodes
- Cache: 5 Redis instances
