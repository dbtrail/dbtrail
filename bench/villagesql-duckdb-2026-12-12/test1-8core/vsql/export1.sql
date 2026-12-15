SELECT * FROM shop.customers INTO OUTFILE '/home/ubuntu/export/customers.csv' FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"';
SELECT * FROM shop.orders INTO OUTFILE '/home/ubuntu/export/orders.csv' FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"';
