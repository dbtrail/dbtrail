SET threads=8; SET memory_limit='14GB';
LOAD mysql;
ATTACH '' AS my (TYPE mysql, READ_ONLY);
COPY (SELECT * FROM my.lakeshop.customers) TO '/root/l2/pq/customers.parquet' (FORMAT parquet);
COPY (SELECT * FROM my.lakeshop.orders) TO '/root/l2/pq/orders.parquet' (FORMAT parquet);
