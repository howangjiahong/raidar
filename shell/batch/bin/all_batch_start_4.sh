#!/bin_batch/bash

#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}


sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_REGIST_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_REGIST_BASE_INFO.log

#sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_LOSS_APPROVAL_INC_MERGE.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_LOSS_APPROVAL_INC_MERGE.log


#sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_01_merge.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_01_merge.log


 
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_02.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_02.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_FACTORY.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_FACTORY.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_03.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_03.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PRPDAUTODISTRIBUTOR_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PRPDAUTODISTRIBUTOR_LIST.log




@
