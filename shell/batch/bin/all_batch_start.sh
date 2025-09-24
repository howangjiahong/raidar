#!/bin_batch/bash

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}

#模块2 3
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_PROP_LOSS_APPROVAL.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PROP_LOSS_APPROVAL.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_CAR_LOSS_APPROVAL.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_LOSS_APPROVAL.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_CLAIMNO_BASE_INFO.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CLAIMNO_BASE_INFO.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_COMPENSATE_BASE_INFO.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_COMPENSATE_BASE_INFO.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_REGIST_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_REGIST_BASE_INFO.log


# module 4
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_CAR_CHECK_LOSS_M.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_CHECK_LOSS_M.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_CAR_VERIFY_LOSS_M.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_VERIFY_LOSS_M.log

#指标
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_01.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_01.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_01.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_01.log

#T+1清单
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_LIST.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_A_LIST.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_A_LIST.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_LIST.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.log

#模块 1
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_DWS_RP_CLM_COLLECT_ACNUM.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_DWS_RP_CLM_COLLECT_ACNUM.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_DWS_RP_YEAR_ACNUM.sh         -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_DWS_RP_YEAR_ACNUM.log

#万下
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_DWS_RP_LESS1W_TSKNUM.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_DWS_RP_LESS1W_TSKNUM.log
#sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_DWS_RP_CLM_LESS1W_ACNUM.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_DWS_RP_CLM_LESS1W_ACNUM.log

#sh /home/bigdata_zhlp/zhlp_pro/bin/start_batchData2Kafka.sh

sh /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_AK_LIST.log
