-- ============================================
-- Synapse Serverless SQL — Views on Parquet Data
-- ============================================
-- Run these in Synapse Studio → Develop → SQL script
-- against the "Built-in" serverless SQL pool.
--
-- Replace:
--   <your-storage-account>  → your ADLS Gen2 storage account name
--   <your-container>        → your filesystem/container name
-- ============================================

-- Create a database for our views
CREATE DATABASE IF NOT EXISTS ecommerce_analytics;
GO

USE ecommerce_analytics;
GO

-- ============================================
-- View 1: Enriched Orders
-- ============================================
CREATE OR ALTER VIEW enriched_orders AS
SELECT *
FROM OPENROWSET(
    BULK 'https://<your-storage-account>.dfs.core.windows.net/<your-container>/processed-data/enriched-orders/**',
    FORMAT = 'PARQUET'
) AS orders;
GO

-- ============================================
-- View 2: Daily Summary
-- ============================================
CREATE OR ALTER VIEW daily_summary AS
SELECT *
FROM OPENROWSET(
    BULK 'https://<your-storage-account>.dfs.core.windows.net/<your-container>/processed-data/daily-summary/**',
    FORMAT = 'PARQUET'
) AS daily;
GO

-- ============================================
-- View 3: Category Summary
-- ============================================
CREATE OR ALTER VIEW category_summary AS
SELECT *
FROM OPENROWSET(
    BULK 'https://<your-storage-account>.dfs.core.windows.net/<your-container>/processed-data/category-summary/**',
    FORMAT = 'PARQUET'
) AS categories;
GO

-- ============================================
-- View 4: Product Summary
-- ============================================
CREATE OR ALTER VIEW product_summary AS
SELECT *
FROM OPENROWSET(
    BULK 'https://<your-storage-account>.dfs.core.windows.net/<your-container>/processed-data/product-summary/**',
    FORMAT = 'PARQUET'
) AS products;
GO

-- Verify all views
SELECT 'enriched_orders' AS tbl, COUNT(*) AS cnt FROM enriched_orders
UNION ALL SELECT 'daily_summary', COUNT(*) FROM daily_summary
UNION ALL SELECT 'category_summary', COUNT(*) FROM category_summary
UNION ALL SELECT 'product_summary', COUNT(*) FROM product_summary;
