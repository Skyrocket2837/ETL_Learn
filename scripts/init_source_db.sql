-- ============================================
-- Sample Data สำหรับ ETL Pipeline (Phase 4)
-- ตาราง: customers, orders, order_items
-- ============================================

-- ตาราง customers
CREATE TABLE IF NOT EXISTS customers (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(150),
    city VARCHAR(50),
    created_at TIMESTAMP DEFAULT NOW()
);

-- ตาราง orders
CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    customer_id INT REFERENCES customers(id),
    order_date DATE NOT NULL,
    status VARCHAR(20) DEFAULT 'pending',
    total_amount DECIMAL(10, 2)
);

-- ตาราง order_items
CREATE TABLE IF NOT EXISTS order_items (
    id SERIAL PRIMARY KEY,
    order_id INT REFERENCES orders(id),
    product_name VARCHAR(100),
    quantity INT,
    unit_price DECIMAL(10, 2)
);

-- ==========================================
-- Insert sample data
-- ==========================================

INSERT INTO customers (name, email, city) VALUES
    ('สมชาย ใจดี', 'somchai@example.com', 'Bangkok'),
    ('สมหญิง รักเรียน', 'somying@example.com', 'Chiang Mai'),
    ('วิชัย เก่งมาก', 'wichai@example.com', 'Bangkok'),
    ('นภา สวยงาม', 'napa@example.com', 'Phuket'),
    ('ประเสริฐ ดีเด่น', 'prasert@example.com', 'Bangkok'),
    ('กมล สุขสันต์', 'kamol@example.com', 'Chiang Mai'),
    ('อรุณ แจ่มใส', 'arun@example.com', 'Khon Kaen'),
    ('ปราณี ใจงาม', 'pranee@example.com', 'Phuket');

INSERT INTO orders (customer_id, order_date, status, total_amount) VALUES
    (1, '2025-01-15', 'completed', 1500.00),
    (1, '2025-02-20', 'completed', 2300.50),
    (2, '2025-01-18', 'completed', 890.00),
    (3, '2025-03-01', 'pending', 4500.00),
    (4, '2025-02-14', 'completed', 1200.00),
    (5, '2025-03-10', 'cancelled', 3200.00),
    (2, '2025-03-15', 'completed', 1750.00),
    (6, '2025-01-22', 'completed', 980.00),
    (7, '2025-02-28', 'pending', 2100.00),
    (8, '2025-03-05', 'completed', 1650.00);

INSERT INTO order_items (order_id, product_name, quantity, unit_price) VALUES
    (1, 'Keyboard', 1, 800.00),
    (1, 'Mouse', 1, 700.00),
    (2, 'Monitor', 1, 2300.50),
    (3, 'USB Cable', 2, 200.00),
    (3, 'Webcam', 1, 490.00),
    (4, 'Laptop Stand', 1, 1500.00),
    (4, 'External SSD', 1, 3000.00),
    (5, 'Headphones', 1, 1200.00),
    (6, 'Tablet', 1, 3200.00),
    (7, 'Keyboard', 1, 850.00),
    (7, 'Mouse Pad', 2, 450.00),
    (8, 'Webcam', 1, 980.00),
    (9, 'Monitor', 1, 2100.00),
    (10, 'Headphones', 1, 1650.00);
