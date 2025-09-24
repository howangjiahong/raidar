#!/bin_batch/bash

#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}

#模块2 3
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_03.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_03.log

