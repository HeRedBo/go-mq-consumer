-- 清理超过 7 天的 consumer_inbox 幂等记录（按 created_at）。
-- 仅提供手工/定时任务执行 SQL，不做分区表、不做自动迁移器。

DELETE FROM `consumer_inbox`
WHERE `created_at` < NOW() - INTERVAL 7 DAY
LIMIT 10000;
