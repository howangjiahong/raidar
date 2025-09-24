#!/bin_batch/bash

#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PROP_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PROP_LOSS_APPROVAL.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CLAIMNO_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CLAIMNO_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.log

