#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh
#脚本功能:      人伤防护网
#编写人  :      chengyang
#编写日期:      2021-02-02
#修改记录:
# sh CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh -s 2021-02-03 -e 2021-02-04
###############################################################################

#############################传入参数判断及取值#################################
#get information
run_info="$@"
sh_name=`echo $0|xargs basename`

#help
Usage(){
   v_month_beg=`date +%Y-%m-01`
   v_lstmonth_end=`date -d "${v_month_beg} last day" +%Y-%m-%d`
   v_year_first=`date "+%Y-01-01"`
   v_year_end_lst=`date -d "${v_year_first} last day" +%Y-%m-%d`
   echo "脚本名称: $sh_name"
   echo "脚本调用: sh $sh_name <-s beg_date> <-e end_date> "
   echo "参数说明: startdate 开始时间；enddate 结束时间"
   echo "使用示例(日): sh $sh_name  -s `date  +"%Y-%m-%d" -d "-1 days"` -e `date "+%Y-%m-%d"` "
   echo "使用示例(月): sh $sh_name  -s ${v_lstmonth_end} -e ${v_month_beg} "
   echo "使用示例(年): sh $sh_name  -s ${v_year_end_lst} -e ${v_year_first} "
   exit 1
}

if [ $# -lt 4 ] #判断输入参数个数
then
        echo "调用${sh_name}错误！"
        echo "请参考如下用法" 
        Usage
fi


#################参数赋值################
while [ $# -gt 0 ]
do
        if [ "$1" = "-s" ]
        then
                shift 1
                BEG_DATE="$1"
        elif [ "$1" = "-e" ]
        then
                shift 1
                END_DATE="$1"
        else
                Usage
    fi
        shift 1
done



#############################加载参数及公共函数#################################
source ~/.zhlp_default.cfg #配置文件路径
source ${SRC_BIN_PATH}/Function.sh #日志处理&kinit认证函数&impala表刷新
source ${SRC_BIN_PATH}/Proc_Function.sh 
source ${SRC_CFG_PATH}/date_deal_fun.sh
source ${SRC_CFG_PATH}/Delete_Partition.sh

KinitTools $KINIT_PARAM
source ${BASE_PATH}/zhlp/cfg/batch_constants.properties

#############################
# Proc_Function.sh SP函数说明
#############################
#Merge_BySql ${TBL_NAME} ${SQL} ${KEYS}  ${LOG_FILE}       --SQL结果直接合并到表#
#Merge_ByTable ${TBL_NAME_P} ${TBL_NAME_F} ${KEYS} ${LOG_FILE}    --两表数据合并#
#Insert_Overwrite ${SQL} ${TBL_NAME} ${LOG_FILE}         --数据插入Orvewrite方式#
#Insert_Append ${SQL} ${TBL_NAME} ${LOG_FILE}               --数据插入APPEND方式# 
#Insert_Iterator ${OWNER} ${TBL_NAME} ${LOG_FILE}                   --插入迭代器#
#Insert_Partition ${SQL} ${LOG_FILE} ${TBL_NAME}                --数据插入分区  # 
#########################################################



#############################
# 定义基本参数(注意引用时大小写一致)
#############################
v_beg_date="${BEG_DATE}"  ##根据实际修改,必改
v_end_date="${END_DATE}"  ##根据实际修改,必改
tbdate=`date "+%Y%m%d"`

part_zone=${v_end_date//-/}
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_COST_LIST_01"
tmp_table_send="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_COST_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_MODEL_PERSON_COST_LIST"

#############################
# 输出日志
# 日志路径： eg:..../bigdata_mis/mis/log/20190420/Develope_Templatel/Develope_Templatel.12345.log
#############################
mkdir -p ${SRC_LOG_PATH}/${tbdate}/
logfile=${SRC_LOG_PATH}/${tbdate}/${sh_name%%.*}.$$.log

#############################
# 获取特定日期,用到即可放开注释
#############################
##v_month_first=`get_month_first $v_beg_date`  ##月初
##v_month_end=`get_month_end $v_beg_date`  ##月末
##v_year_first=`get_year_first $v_beg_date`   ##年初
##v_month_first_lstm=`get_lastmonth_first $v_beg_date` ##上月初
##v_lastmonth_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
##v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
##v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################

#############################
# SQL语句赋值
#############################
#说明query功能

#人伤防护网
query_1="
select
date_sub('${currenttime}',1)                                 as stat_dt
,a.registno                                                  as regist_no
,'ZHLP_0261'                                                 as quota_type
,c.reallossapprovalamount                                    as stat_num_amt
,c.cost_itm_cd                                               as cost_itm_cd
,c.cost_itm_nm                                               as cost_itm_nm
,a.certa_usercode                                            as emp_no
,a.certa_username                                            as emp_nm
,a.certa_mobile                                              as emp_phone
,a.certa_comcode                                             as emp_org_no
,a.verifyenddate                                             as aprv_ed_dt
,''                                                          as rules_desc
,a.injured_name                                              as injured_name
,a.item_no                                                   as item_no
,''                                                          as license_no
,c.cost_refrence_amt                                         as cost_refrence_amt
,c.Loss_Aprv_Amt                                             as cost_loss_aprv_amt
,b.sum_verify_loss_amt                                       as sum_verify_loss_amt
,e.levl_1_cmpn_no                                            as org_no_1
,e.levl_2_cmpn_no                                            as org_no_2
,e.levl_3_cmpn_no                                            as org_no_3
,e.levl_4_cmpn_no                                            as org_no_4
,e.levl_5_cmpn_no                                            as org_no_5
,e.levl_6_cmpn_no                                            as org_no_6
,f.province_code                                             as prvc_cd
,f.city_code                                                 as city_cd
,f.county_code                                               as coty_cd
,'I'                                                         as etl_stat_cd
,''                                                          as etl_sys_cd
,'CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh'                     as etl_job
,''                                                          as etl_src
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_inst_dttm
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_upd_dttm
,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from
    (
      select registno,certa_usercode,certa_username,certa_mobile,certa_comcode,
      item_no,verifyenddate,injured_name,license_no from (
         select registno,certa_usercode,certa_username,certa_mobile,certa_comcode
         ,item_no,verifyenddate,injured_name,license_no,row_number() over(partition by item_no order by verifyenddate desc) rn
         from ${owner_1}.claim_person_loss_approval
          where verifyflag in ('1', '3') 
           -- and part_zone = '${part_zone}'
      )zz
      where rn =1
    ) a
    inner join
         (
         select item_no, sum(sum_verify_amt) as sum_verify_loss_amt --核损最终的金额
         from ${owner_1}.claim_person_loss_approval
         where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
           and verifyflag in ('1', '3') 
         --  and part_zone = '${part_zone}'
         group by item_no
         ) b
      on a.item_no = b.item_no
    inner join
         (
         select item_no,cost_itm_cd,cost_itm_nm,Loss_Aprv_Amt,Cost_Refrence_Amt,(Loss_Aprv_Amt-Cost_Refrence_Amt) as reallossapprovalamount
         from ${owner_1}.claim_person_over_payment_fee_base_info 
        -- where part_zone = '${part_zone}'
         )c
      on a.item_no = c.item_no
    inner join (select itemid from ch_zjc.clmbusi_prplperson where sumlossapprovalamount - sumreferenceamout > 0) e
    on a.Item_no = e.itemid
    left join ${owner_2}.employee_company_structure_bussiness_A e
      on a.certa_comcode = e.company_no
    left join ${owner_2}.dt_t_pub_policy_region_cfg f
      on a.certa_comcode = f.org_code 

"

#指标数据插入投递表
query_2="
alter table ${tmp_table_send}  drop if exists partition(part_zone='$delete_part_zone');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select
       t1.stat_dt
      ,t1.regist_no
      ,t1.quota_type
      ,t1.stat_num_amt
      ,t1.cost_itm_cd
      ,t1.cost_itm_nm
      ,t1.emp_no
      ,t1.emp_nm
      ,t1.emp_phone
      ,t1.emp_org_no
      ,t1.aprv_ed_dt
      ,t1.rules_desc
      ,t1.injured_nm
      ,t1.item_no
      ,t1.license_no
      ,t1.cost_refrence_amt
      ,t1.cost_loss_aprv_amt
      ,t1.sum_verify_loss_amt
      ,t1.org_no_1
      ,t1.org_no_2
      ,t1.org_no_3
      ,t1.org_no_4
      ,t1.org_no_5
      ,t1.org_no_6
      ,t1.prvc_cd
      ,t1.city_cd
      ,t1.coty_cd
      ,'D' as etl_stat_cd
      ,t1.etl_sys_cd
      ,t1.etl_job
      ,t1.etl_src
      ,t1.etl_inst_dttm
      ,t1.etl_upd_dttm
      ,t1.rowlock
from ${owner_2}.claim_quota_model_person_cost_list t1
left join ${owner_2}.tmp_claim_quota_model_person_cost_list_01 t2
  on t1.stat_dt = t2.stat_dt
  and t1.quota_type = t2.quota_type
  and t1.cost_itm_cd = t2.cost_itm_cd
  and t1.item_no = t2.item_no
where part_zone = '${part_zone}' and t2.quota_type is null
union all
select
       t1.stat_dt
      ,t1.regist_no
      ,t1.quota_type
      ,t1.stat_num_amt
      ,t1.cost_itm_cd
      ,t1.cost_itm_nm
      ,t1.emp_no
      ,t1.emp_nm
      ,t1.emp_phone
      ,t1.emp_org_no
      ,t1.aprv_ed_dt
      ,t1.rules_desc
      ,t1.injured_nm
      ,t1.item_no
      ,t1.license_no
      ,t1.cost_refrence_amt
      ,t1.cost_loss_aprv_amt
      ,t1.sum_verify_loss_amt
      ,t1.org_no_1
      ,t1.org_no_2
      ,t1.org_no_3
      ,t1.org_no_4
      ,t1.org_no_5
      ,t1.org_no_6
      ,t1.prvc_cd
      ,t1.city_cd
      ,t1.coty_cd
      ,t1.etl_stat_cd
      ,t1.etl_sys_cd
      ,t1.etl_job
      ,t1.etl_src
      ,t1.etl_inst_dttm
      ,t1.etl_upd_dttm
      ,t1.rowlock
from ${owner_2}.tmp_claim_quota_model_person_cost_list_01 t1
"

#  结果表
query_10="
alter table ${table} add if not exists partition(part_zone='$part_zone');
insert overwrite table ${table} partition(part_zone='$part_zone')
select
       t1.stat_dt
      ,t1.regist_no
      ,t1.quota_type
      ,t1.stat_num_amt
      ,t1.cost_itm_cd
      ,t1.cost_itm_nm
      ,t1.emp_no
      ,t1.emp_nm
      ,t1.emp_phone
      ,t1.emp_org_no
      ,t1.aprv_ed_dt
      ,t1.rules_desc
      ,t1.injured_nm
      ,t1.item_no
      ,t1.license_no
      ,t1.cost_refrence_amt
      ,t1.cost_loss_aprv_amt
      ,t1.sum_verify_loss_amt
      ,t1.org_no_1
      ,t1.org_no_2
      ,t1.org_no_3
      ,t1.org_no_4
      ,t1.org_no_5
      ,t1.org_no_6
      ,t1.prvc_cd
      ,t1.city_cd
      ,t1.coty_cd
      ,t1.etl_stat_cd
      ,t1.etl_sys_cd
      ,t1.etl_job
      ,t1.etl_src
      ,t1.etl_inst_dttm
      ,t1.etl_upd_dttm
      ,t1.rowlock
from ${owner_2}.tmp_claim_quota_model_person_cost_list_01 t1
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_10"   ${logfile}
Insert_Partition "${query_10}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_PERSON_COST_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_PERSON_COST_LIST.sh"   ${logfile}
Shlog "INFO" "人伤防护网"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

