1. Creating the Instacart Database
CREATE DATABASE instacart_db;
USE instacart_db;

2. Creating Departments table
CREATE TABLE departments (
    department_id INT PRIMARY KEY,
    department VARCHAR(100) NOT NULL
);

3. Creating the Aisles Table
CREATE TABLE aisles (
    aisle_id INT PRIMARY KEY,
    aisle VARCHAR(100) NOT NULL
);

4. Creating the Products Table
CREATE TABLE products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    aisle_id INT,
    department_id INT,
    FOREIGN KEY (aisle_id) REFERENCES aisles(aisle_id),
    FOREIGN KEY (department_id) REFERENCES departments(department_id)
);

5. Creating the Orders Table
CREATE TABLE orders (
    order_id INT PRIMARY KEY,
    user_id INT,
    eval_set VARCHAR(20),
    order_number INT,
    order_dow INT,
    order_hour_of_day INT,
    days_since_prior_order FLOAT
);

6. Creating the Order Items Table
CREATE TABLE order_items (
    order_id INT,
    product_id INT,
    add_to_cart_order INT,
    reordered INT,
    PRIMARY KEY (order_id, product_id, add_to_cart_order),
    FOREIGN KEY (order_id) REFERENCES orders(order_id),
    FOREIGN KEY (product_id) REFERENCES products(product_id)
);


Verification of Data Import
To confirm that all records were successfully loaded into the database, the following verification query was executed:

SELECT 'departments' AS table_name, COUNT(*) FROM departments
UNION ALL
SELECT 'aisles', COUNT(*) FROM aisles
UNION ALL
SELECT 'products', COUNT(*) FROM products
UNION ALL
SELECT 'orders', COUNT(*) FROM orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM order_items;


Data Quality Audit
To ensure the dataset contains valid values, the following validation query was executed:

SELECT *
FROM orders
WHERE order_dow NOT BETWEEN 0 AND 6;
