-- Create database manually if needed:
-- CREATE DATABASE sme_social;

CREATE TABLE IF NOT EXISTS accounts (
    account_id SERIAL PRIMARY KEY,
    handle VARCHAR(255) UNIQUE NOT NULL,
    platform VARCHAR(50) NOT NULL, -- 'instagram'
    country VARCHAR(50) NOT NULL,  -- 'Ireland' or 'Nigeria'
    sector VARCHAR(50) NOT NULL,   -- 'fashion', 'tech', 'retail', 'beauty'
    followers INTEGER,
    scraped_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS posts (
    post_id VARCHAR(100) PRIMARY KEY,  -- a stable id from the platform
    account_id INTEGER REFERENCES accounts(account_id),
    platform VARCHAR(50) NOT NULL,
    country VARCHAR(50) NOT NULL,
    sector VARCHAR(50) NOT NULL,
    post_url TEXT,
    content_type VARCHAR(50),          -- 'image', 'video', 'reel', etc.
    caption TEXT,
    hashtags TEXT,
    posted_at TIMESTAMP,
    likes INTEGER,
    comments INTEGER,
    shares INTEGER,
    views INTEGER,
    saved INTEGER,
    followers_at_post INTEGER,
    scraped_at TIMESTAMP DEFAULT NOW()
);