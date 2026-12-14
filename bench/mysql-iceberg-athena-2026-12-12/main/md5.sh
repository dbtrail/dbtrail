#!/bin/bash
# md5.sh <tag>: md5 of each question's rows from MySQL and from Athena (as printed, and sorted), to compare with fourport.sh on the other box
cd /root/l2; tag=$1
for q in q1 q2 q3 q4; do for w in mysql athena; do f=out/$q.$tag.$w.tsv; [ -f $f ] && echo "$q $w: $(md5sum < $f | cut -c1-32) sorted $(sort $f | md5sum | cut -c1-32) rows $(wc -l < $f)"; done; done > logs/md5_$tag.log 2>&1
