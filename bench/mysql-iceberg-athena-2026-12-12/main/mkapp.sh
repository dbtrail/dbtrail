#!/bin/bash
# eight files of 2,500 statements each: one round of the application
cd /root/l2
for f in 1 2 3 4 5 6 7 8; do awk -v seed=$f 'BEGIN { srand(seed); for (i = 0; i < 2500; i++) { r = rand();
  if (r < 0.8) printf "SELECT * FROM orders WHERE id = %d;\n", 1 + int(rand() * 40000000);
  else if (r < 0.9) printf "SELECT id, created_at, amount FROM orders WHERE customer_id = %d ORDER BY created_at DESC LIMIT 10;\n", 1 + int(rand() * 800000);
  else printf "INSERT INTO orders (customer_id, created_at, status, country, amount) VALUES (%d, NOW(), \"pending\", \"CO\", 19.90);\n", 1 + int(rand() * 800000); } }' > app$f.sql; done
wc -l app1.sql
