#!/bin/bash
# x_bufferpool.sh: new in test 3. It ran once, by hand (pasted into the machine's terminal, not as a file), at 18:12:44 UTC, after the repeat run.
# It does not measure. It reads how much of the buffer pool was in use and how many disk reads InnoDB had done since it started.
cd /root/v4; export HOME=/root
{ echo "== x_bufferpool: at the very end (after the repeat run), how much of the 4 GB buffer pool was in use and how many disk reads InnoDB had done since it started"; date -u
mysql -e "SELECT @@innodb_buffer_pool_size/1024/1024 AS pool_mb, @@innodb_page_size AS page; SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_buffer_pool_pages_total','Innodb_buffer_pool_pages_free','Innodb_buffer_pool_pages_data','Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_reads','Innodb_buffer_pool_read_requests','Innodb_buffer_pool_wait_free','Innodb_data_reads','Innodb_data_fsyncs','Innodb_log_waits','Uptime'); SELECT table_schema, ROUND(SUM(data_length+index_length)/1024/1024) AS mb FROM information_schema.tables WHERE table_schema IN ('shop','small') GROUP BY table_schema; SELECT COUNT(*) FROM shop.orders"
df -h / | tail -1; nproc; grep -m1 'model name' /proc/cpuinfo; } > x_bufferpool.txt 2>&1
