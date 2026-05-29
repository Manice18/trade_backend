-- Update stream categories to new 5-category system: DeFi, Gaming, Arts, Education, Others
-- Map all existing streams with old categories to 'Others' per migration strategy

UPDATE streams
SET category = 'Others'
WHERE category IN (
    'Music',
    'Art & Design',
    'Technology',
    'Business',
    'Lifestyle',
    'Entertainment',
    'Sports',
    'Other'
);

-- After migration, only valid categories should remain: DeFi, Gaming, Arts, Education, Others, NULL
