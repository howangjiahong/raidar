#!/bin_batch/bash
#风险监控
#00 05 * * * sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/all_batch_start.sh 

v_beg_date=`date  +"%Y-%m-%d" -d "-1 days"`
v_end_date=`date "+%Y-%m-%d"`

mkdir /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}

sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.log
#宽表-定损单信息(人)-宽表生成逻辑
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_LOSS_APPROVAL.log
#sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_CAR_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_CAR_LOSS_APPROVAL.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_LOSS_APPROVAL.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_LOSS_APPROVAL.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_REGIST_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_REGIST_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CLAIMNO_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CLAIMNO_BASE_INFO.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PROP_LOSS_APPROVAL.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PROP_LOSS_APPROVAL.log


#人伤超标费用项金额基本信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.log
#人伤凯泰铭检测结果基本信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.log
#人伤反黄牛反嫁接检测规则基本信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.log
# 任务流表中-降赔审核通过数据
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.log
#-修理厂基本信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh  -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.log

#配件商基本信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.log

#人伤防渗漏
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/ClAIM_PERSON_FSL_BASE_INFO.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/ClAIM_PERSON_FSL_BASE_INFO.log



sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_01.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_01.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_01.sh     -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_01.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_02.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_02.log


#AK项目、自建反欺诈检出金额清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.log
# 人伤反嫁接模型-人伤打假金额、清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.log
# 自建反欺诈检出金额清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_ZJFQZ_AMOUNT_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_ZJFQZ_AMOUNT_LIST.log
# 自建反欺诈清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_ZJFQZ_LIST.log
# 人伤反嫁接清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh      -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RSFJJ_LIST.log


#人伤防护网
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_COST_LIST.log
#人伤反黄牛K项目-伤者口径
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.log
# 人伤反黄牛K项目-报案口径
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.log
# 车物渗漏AK项目检出金额规则明细清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_AK_LIST.log
# 自建反欺诈检出金额规则明细清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_FRAUD_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_FRAUD_LIST.log
# 人伤K项目检出金额规则明细清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_K_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_K_LIST.log
# 人伤反嫁接检出金额规则明细清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_REVERSE_LIST.log
#人伤反黄牛检出金额规则明细清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_MODEL_RULE_PERSON_SCALP_LIST.log





#修理厂
#修理厂基础信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_REPAIR_BRAND_BASE_INFO.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_REPAIR_BRAND_BASE_INFO.log
#修理厂汇总指标
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_04.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_04.log
#修理厂清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh    -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.log



#车物-查勘-风险审核-分先发起-发起率 -风险落实-命中率 -风险滞留-调查滞留率 2、配件商相关
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_02.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_02.log
#车物-查勘-风险审核-分先发起-发起率 -风险落实-命中率 -风险滞留-调查滞留率 清单明细
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.log
#品牌案件清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_BRDPART_LIST.log
#外修厂案件清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_LIST.log
#厂商指标信息（外修厂、配件商）
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_FACTORY.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_FACTORY.log
#脚本功能:      1、车险结案监控(承保机构,人伤,服务)
#                  -伤者人均基础数据
#                  -残亡人均基础数据
#                  -非残亡人均基础数据
#                  -伤残率基础数据
#                  -核减率
#                  -三期人均  

#人伤渗漏预警 
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_03.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_03.log
#外修厂清单   外修减损金额，外修费用成本率（年）
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.log
#维修资源_配件商名称清单
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.log
#外修厂清单   外修减损金额，外修费用成本率（天）--集成到外修厂清单（年）脚本中了
#sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.log
#汽配商供应机构信息
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_PRPDAUTODISTRIBUTOR_LIST.sh   -s ${v_beg_date} -e ${v_end_date} > /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/log/${v_end_date}/CLAIM_PRPDAUTODISTRIBUTOR_LIST.log



