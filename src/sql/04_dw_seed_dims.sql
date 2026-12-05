USE fleet_dw;

INSERT INTO dim_event_type (event_type, severity) VALUES
    ('HARSH_BRAKING', 'warning'),
    ('HARSH_ACCEL', 'warning'),
    ('OVERSPEED', 'warning'),
    ('FUEL_DROP', 'critical')
ON DUPLICATE KEY UPDATE
    severity = VALUES(severity);

INSERT INTO dim_time (time_key, `date`, hour, day_of_week, is_weekend)
WITH RECURSIVE calendar_dates AS (
    SELECT DATE('2026-11-20') AS calendar_date
    UNION ALL
    SELECT DATE_ADD(calendar_date, INTERVAL 1 DAY)
    FROM calendar_dates
    WHERE calendar_date < DATE('2026-12-10')
),
hour_values AS (
    SELECT 0 AS hour_of_day
    UNION ALL
    SELECT hour_of_day + 1
    FROM hour_values
    WHERE hour_of_day < 23
)
SELECT
    CAST(
        CONCAT(DATE_FORMAT(calendar_date, '%Y%m%d'), LPAD(hour_of_day, 2, '0'))
        AS UNSIGNED
    ),
    calendar_date,
    hour_of_day,
    WEEKDAY(calendar_date) + 1,
    WEEKDAY(calendar_date) >= 5
FROM calendar_dates
, hour_values
ON DUPLICATE KEY UPDATE
    `date` = VALUES(`date`),
    hour = VALUES(hour),
    day_of_week = VALUES(day_of_week),
    is_weekend = VALUES(is_weekend);
