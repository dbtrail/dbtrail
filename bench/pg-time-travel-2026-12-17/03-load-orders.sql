-- Run as the RDS master user, connected to database shop.
-- 1,000,000 orders. Almost all are older than two days. About 600 are
-- 'paid' within the last 20 hours: those are the ones the refund script hits.
-- Row 9001 is ACME Corp, 4999.00, paid, a few hours old.
\timing on
SELECT version();

CREATE TABLE public.orders (
  id         bigint PRIMARY KEY,
  customer   text,
  amount     numeric(10,2),
  status     text,
  created_at timestamptz
);

INSERT INTO public.orders (id, customer, amount, status, created_at)
SELECT g,
       'customer-' || (g % 50000),
       round((random() * 900 + 10)::numeric, 2),
       (ARRAY['paid','shipped','cancelled','paid'])[1 + (g % 4)],
       now() - interval '2 days' - (random() * interval '400 days')
FROM generate_series(1, 1000000) AS g;

-- the recent paid orders (about 600)
UPDATE public.orders
   SET status = 'paid',
       created_at = now() - (1 + random() * 19) * interval '1 hour'
 WHERE id % 1667 = 0;

UPDATE public.orders
   SET customer = 'ACME Corp', amount = 4999.00, status = 'paid',
       created_at = now() - interval '3 hours'
 WHERE id = 9001;

VACUUM ANALYZE public.orders;

SELECT count(*) AS total_rows FROM public.orders;
SELECT count(*) AS paid_last_day FROM public.orders
 WHERE status = 'paid' AND created_at > now() - interval '1 day';
SELECT id, customer, amount, status, created_at FROM public.orders WHERE id = 9001;
SELECT pg_size_pretty(pg_total_relation_size('public.orders')) AS table_size;
