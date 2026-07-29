CREATE TABLE IF NOT EXISTS users (
    user_id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    city VARCHAR(100),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders (
    order_id SERIAL PRIMARY KEY,
    user_id INT REFERENCES users(user_id),
    amount DECIMAL(10, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Initial seed data (Canadian context)
INSERT INTO users (name, city, updated_at) VALUES
('Alex Mercer', 'Toronto', '2026-07-20 10:00:00'),
('Sarah Connor', 'Vancouver', '2026-07-21 11:00:00'),
('David Miller', 'Montreal', '2026-07-22 12:00:00');

INSERT INTO orders (user_id, amount, created_at) VALUES
(1, 1500.00, '2026-07-20 10:30:00'),
(2, 3200.50, '2026-07-21 11:15:00'),
(1, 800.00,  '2026-07-22 09:00:00');