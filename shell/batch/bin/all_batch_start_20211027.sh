#!/bin_batch/bash

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_20211025.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_20211025.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL_20211109.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL_20211109.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_01_20211026.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_01_20211026.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_LIST_20211115.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_LIST_20211115.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST_20211118.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST_20211118.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST_20211118.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST_20211118.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_02_20211026.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_02_20211026.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST_20211122.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST_20211122.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST_20211025.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST_20211025.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST_20211026.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST_20211026.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_02.sh  -s ${v_beg_date} -e ${v_end_date}  > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_02.log
