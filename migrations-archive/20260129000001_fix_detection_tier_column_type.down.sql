UPDATE moderation_events SET detection_tier = LEFT(detection_tier, 20)
  WHERE LENGTH(detection_tier) > 20;
ALTER TABLE moderation_events ALTER COLUMN detection_tier TYPE VARCHAR(20);
