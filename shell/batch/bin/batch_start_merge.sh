
#!/bin_batch/bash

#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}

# 主题
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_LOSS_APPROVAL.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_LOSS_APPROVAL.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CLAIMNO_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_CLAIMNO_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PROP_LOSS_APPROVAL.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PROP_LOSS_APPROVAL.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PRPL_CAR_REPAIR.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PRPL_CAR_REPAIR.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PRPDAUTODISTRIBUTOR_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_PRPDAUTODISTRIBUTOR_LIST.log



sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_REGIST_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_REGIST_BASE_INFO.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.log

### 应用
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_01.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_01.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_02.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_02.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_FACTORY.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_FACTORY.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_01.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_01.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_02.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_02.log





## 清单


sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.log


sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.log

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/panwei_log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.log



@

