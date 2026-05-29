-- Replace Education category with Crypto
-- Migrate any existing Education streams to Others

UPDATE streams
SET category = 'Others'
WHERE category = 'Education';
