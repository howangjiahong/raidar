#!/bin_batch/bash

#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL.log
#sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_CAR_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_CAR_LOSS_APPROVAL.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.log


sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_02.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_02.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_ZJFQZ_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_ZJFQZ_AMOUNT_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_LIST.log



sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_AK_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_FRAUD_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_FRAUD_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_K_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_K_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.log

