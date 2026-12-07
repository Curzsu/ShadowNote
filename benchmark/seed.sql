INSERT INTO users (id, nickname, avatar, tags_json)
VALUES (990001, 'Feed benchmark author', 'https://example.invalid/avatar.jpg', JSON_ARRAY('Java', 'MySQL'));

SET SESSION cte_max_recursion_depth = 5000;
INSERT INTO know_posts (id, title, description, tags, img_urls, creator_id, status, visible, publish_time)
WITH RECURSIVE numbers (n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5000
)
SELECT 910000000000000000 + n, CONCAT('Feed benchmark post ', n),
       'Synthetic summary for a public Feed card.',
       JSON_ARRAY('Java', 'Redis', 'MySQL'), JSON_ARRAY('https://example.invalid/cover.jpg'),
       990001, 'published', 'public', DATE_ADD('2026-01-01 00:00:00', INTERVAL n SECOND)
FROM numbers;
