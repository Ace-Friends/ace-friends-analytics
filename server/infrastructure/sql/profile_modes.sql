WITH
    creations AS (
        SELECT
            actor_id,
            profile_id,
            argMin(search_type, (occurred_at, search_type)) AS mode,
            min(occurred_at) AS created_at
        FROM product_events
        WHERE channel = 'backend'
          AND event_name = 'profile_completed'
          AND match(actor_id, '^user_[1-9][0-9]{0,18}$')
          AND profile_id > 0
          AND search_type IN ('JUST_PLAY', 'REAL_MEETING')
          AND occurred_at < {period_end:DateTime64(6, 'UTC')}
          AND occurred_at <= {as_of:DateTime64(6, 'UTC')}
        GROUP BY actor_id, profile_id
    ),
    ranked AS (
        SELECT actor_id, mode, created_at,
            row_number() OVER (
                PARTITION BY actor_id ORDER BY created_at, profile_id
            ) AS account_rank,
            row_number() OVER (
                PARTITION BY actor_id, mode ORDER BY created_at, profile_id
            ) AS mode_rank
        FROM creations
    )
-- Apply the lower bound only after ranking the full observed history.
SELECT
    if(grouping(mode) = 1, 'ALL', mode) AS segment,
    count() AS created_profiles,
    uniqExact(actor_id) AS unique_creators,
    countIf(account_rank = 1) AS first_registrations,
    countIf(account_rank > 1 AND mode_rank = 1) AS second_mode_users,
    countIf(mode_rank > 1) AS recreated_profiles
FROM ranked
WHERE created_at >= {period_start:DateTime64(6, 'UTC')}
GROUP BY GROUPING SETS ((mode), ())
