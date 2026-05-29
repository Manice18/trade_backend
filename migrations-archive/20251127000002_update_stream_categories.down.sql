-- Rollback migration for stream categories update
-- Note: Cannot restore original category values as they were mapped to 'Others'
-- This is a lossy migration - rollback will keep 'Others' for all affected streams

-- No changes needed for rollback since we cannot restore the original category values
-- The down migration exists for completeness but does not reverse the data changes
