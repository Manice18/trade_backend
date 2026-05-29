DROP TABLE IF EXISTS gifter_level_configs;
DROP TABLE IF EXISTS user_gifter_progress;

ALTER TABLE regular_gifts
DROP COLUMN IF EXISTS xp;
