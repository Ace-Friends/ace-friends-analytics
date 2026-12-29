SELECT
    uniqExactIf(actor_id,
        event_name = 'app_opened'
        AND channel = 'mini_app'
        AND match(actor_id, '^tg_[1-9][0-9]{0,18}$')
    ) AS opened,
    uniqExactIf(actor_id,
        event_name = 'onboarding_started'
        AND channel = 'mini_app'
        AND match(actor_id, '^tg_[1-9][0-9]{0,18}$')
    ) AS started,
    uniqExactIf(actor_id,
        event_name = 'profile_completed'
        AND channel = 'backend'
        AND profile_id > 0 AND search_type = 'JUST_PLAY'
        AND match(actor_id, '^user_[1-9][0-9]{0,18}$')
    ) AS completed
FROM product_events
WHERE occurred_at >= {period_start:DateTime64(6, 'UTC')}
  AND occurred_at < {period_end:DateTime64(6, 'UTC')}
  AND occurred_at <= {as_of:DateTime64(6, 'UTC')}
