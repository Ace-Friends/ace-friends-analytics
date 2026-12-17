-- Determine the first opening across all history before filtering the cohort.
WITH
    events AS (
        SELECT actor_id, event_name, occurred_at
        FROM product_events
        WHERE channel = 'mini_app'
          AND occurred_at <= {as_of:DateTime64(6, 'UTC')}
    ),
    openings AS (
        SELECT actor_id, min(occurred_at) AS opened_at
        FROM events
        WHERE event_name = 'app_opened'
        GROUP BY actor_id
    ),
    cohort AS (
        SELECT actor_id, opened_at FROM openings
        WHERE opened_at >= {period_start:DateTime64(6, 'UTC')}
          AND opened_at < {period_end:DateTime64(6, 'UTC')}
    ),
    starts AS (
        SELECT c.actor_id AS actor_id, c.opened_at AS opened_at,
            minOrNullIf(e.occurred_at,
                e.event_name = 'onboarding_started'
                AND e.occurred_at >= c.opened_at
                AND e.occurred_at <= c.opened_at + toIntervalDay({window_days:UInt8})
            ) AS started_at
        FROM cohort AS c INNER JOIN events AS e ON c.actor_id = e.actor_id
        GROUP BY c.actor_id, c.opened_at
    ),
    progression AS (
        SELECT s.actor_id AS actor_id, s.opened_at AS opened_at,
            s.started_at AS started_at,
            countIf(e.event_name = 'profile_completed'
                AND e.occurred_at >= s.started_at
                AND e.occurred_at <= s.opened_at + toIntervalDay({window_days:UInt8})
            ) > 0 AS completed
        FROM starts AS s INNER JOIN events AS e ON s.actor_id = e.actor_id
        GROUP BY s.actor_id, s.opened_at, s.started_at
    )
SELECT count() AS opened,
    countIf(started_at IS NOT NULL) AS started,
    countIf(completed) AS completed,
    countIf(opened_at + toIntervalDay({window_days:UInt8}) > {as_of:DateTime64(6, 'UTC')}) AS observing
FROM progression
