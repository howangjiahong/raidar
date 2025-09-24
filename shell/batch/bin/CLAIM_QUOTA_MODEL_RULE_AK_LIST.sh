#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh
#脚本功能:      车物渗漏AK项目检出金额规则明细清单
#编写人  :      chengyang
#编写日期:      2021-02-02
#修改记录:
# sh CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh -s 2020-02-03 -e 2020-02-04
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

owner_1="ch_zzt_zhlp"
owner_2="ch_zyy_zhlp"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_2}.TMP_CLAIM_QUOTA_MODEL_RULE_AK_LIST_01"
tmp_table_send="${owner_2}.TMP_CLAIM_QUOTA_MODEL_RULE_AK_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_MODEL_RULE_AK_LIST"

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

#A项目-锁死规则初步检出金额、清单
query_1="
select
      a.statistic_time                                            as Stat_Dt
     ,a.registno                                                  as Regist_No
     ,a.lossapprovalid                                            as Loss_Aprv_No
     ,'ZHLP_0040'                                                 as Quota_Type
     ,a.statistic_num                                             as Stat_Num_Amt
     ,a.survey_user_code                                          as Emp_No
     ,a.survey_user_name                                          as Emp_Nm
     ,a.mobile                                                    as Emp_Phone
     ,a.comcode                                                   as Emp_Org_No
     ,b.id                                                        as Id
     ,a.verifyenddate                                             as Aprv_Ed_Dt
     ,a.licenseno                                                 as License_No
     ,b.inserttimeforhis                                          as Inserthis_Dttm
     ,b.operatetimeforhis                                         as Operaterhis_Dttm
     ,b.rulename                                                  as Rule_Nm
     ,''                                                          as Rule_Cd
     ,a.comcode1                                                  as Org_No_1
     ,a.comcode2                                                  as Org_No_2
     ,a.comcode3                                                  as Org_No_3
     ,a.comcode4                                                  as Org_No_4
     ,a.comcode5                                                  as Org_No_5
     ,a.comcode6                                                  as Org_No_6
     ,a.province_code                                             as Prvc_Cd
     ,a.city_code                                                 as City_Cd
     ,a.county_code                                               as Coty_Cd
     ,'I'                                                         as Etl_Stat_Cd
     ,''                                                          as Etl_Sys_Cd
     ,''                                                          as Etl_Job
     ,''                                                          as Etl_Src
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_inst_dttm
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_upd_dttm
     ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.claim_quota_model_ak_amount_list a
 inner join (select
                   a.id
                  ,a.lossseqno
                  ,a.operatetimeforhis
                  ,a.inserttimeforhis
                  ,concat_ws('/', a.checktypename, a.checklistitemname) as rulename
             from (select distinct
                          id                                                  --主键
                         ,lossseqno                                           
                         ,operatetimeforhis                                   --操作时间
                         ,inserttimeforhis                                    --插入时间
                         ,case when checktype = '0' then '触发' 
                               when checktype = '1' then '被触发'
                          end as checktypename                                --触发类型名称
                         ,case when checklistitem = '1' then '重复性' 
                               when checklistitem = '2' then '包含' 
                               when checklistitem = '3' then '互斥' 
                               when checklistitem = '4' then '即修且换' 
                               when checklistitem = '5' then '包含'
                          end as checklistitemname                            --锁死规则检查项名称
                   from ch_zjc.clmbusi_prpllockingrule                        --一账通锁死规则触发记录表
                    where checktime > 0                                       --触发条件
                      and checktype = '0'                                     --触发类型:0：触发 ,1：被触发
                      and checklistitem <>'5'                                 --总成类
                      and checklistitem <> '1'                                --重复性
                      and losscompanyamount > 0                               --本地报价
                      and dml_type <> 'D'
                   ) a
             group by a.id
                     ,a.lossseqno
                     ,a.operatetimeforhis
                     ,a.inserttimeforhis
                     ,concat_ws('/', a.checktypename, a.checklistitemname)
 )b
 on a.lossapprovalid = b.lossseqno
 where a.part_zone = '${part_zone}' and a.quota_type = '1'  

"

#A项目-预警规则初步检出金额、清单
query_2="
select
      a.statistic_time                                            as Stat_Dt
     ,a.registno                                                  as Regist_No
     ,a.lossapprovalid                                            as Loss_Aprv_No
     ,'ZHLP_0046'                                                 as Quota_Type
     ,a.statistic_num                                             as Stat_Num_Amt
     ,a.survey_user_code                                          as Emp_No
     ,a.survey_user_name                                          as Emp_Nm
     ,a.mobile                                                    as Emp_Phone
     ,a.comcode                                                   as Emp_Org_No
     ,b.id                                                        as Id
     ,a.verifyenddate                                             as Aprv_Ed_Dt
     ,a.licenseno                                                 as License_No
     ,b.inserttimeforhis                                          as Inserthis_Dttm
     ,''                                                          as Operaterhis_Dttm
     ,b.rulename                                                  as Rule_Nm
     ,''                                                          as Rule_Cd
     ,a.comcode1                                                  as Org_No_1
     ,a.comcode2                                                  as Org_No_2
     ,a.comcode3                                                  as Org_No_3
     ,a.comcode4                                                  as Org_No_4
     ,a.comcode5                                                  as Org_No_5
     ,a.comcode6                                                  as Org_No_6
     ,a.province_code                                             as Prvc_Cd
     ,a.city_code                                                 as City_Cd
     ,a.county_code                                               as Coty_Cd
     ,'I'                                                         as Etl_Stat_Cd
     ,''                                                          as Etl_Sys_Cd
     ,''                                                          as Etl_Job
     ,''                                                          as Etl_Src
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_inst_dttm
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_upd_dttm
     ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.claim_quota_model_ak_amount_list a
 inner join (select distinct id,lossapprovalid,rulename,inserttimeforhis 
               from ch_zjc.clmbusi_prplyizhangtonghis 
			  where dml_type <> 'D') b --一账通反渗漏交互历史数据表
    on a.lossapprovalid = b.lossapprovalid
 where a.part_zone= '${part_zone}'
   and a.quota_type = '2'
"

#K项目-初步检出金额、清单
query_3="
select
      a.statistic_time                                            as Stat_Dt
     ,a.registno                                                  as Regist_No
     ,a.lossapprovalid                                            as Loss_Aprv_No
     ,'ZHLP_0054'                                                 as Quota_Type
     ,a.statistic_num                                             as Stat_Num_Amt
     ,a.survey_user_code                                          as Emp_No
     ,a.survey_user_name                                          as Emp_Nm
     ,a.mobile                                                    as Emp_Phone
     ,a.comcode                                                   as Emp_Org_No
     ,b.id                                                        as Id
     ,a.verifyenddate                                             as Aprv_Ed_Dt
     ,a.licenseno                                                 as License_No
     ,b.inserttimeforhis                                          as Inserthis_Dttm
     ,b.operatetimeforhis                                         as Operaterhis_Dttm
     ,b.claimrisk                                                 as Rule_Nm
     ,''                                                          as Rule_Cd
     ,a.comcode1                                                  as Org_No_1
     ,a.comcode2                                                  as Org_No_2
     ,a.comcode3                                                  as Org_No_3
     ,a.comcode4                                                  as Org_No_4
     ,a.comcode5                                                  as Org_No_5
     ,a.comcode6                                                  as Org_No_6
     ,a.province_code                                             as Prvc_Cd
     ,a.city_code                                                 as City_Cd
     ,a.county_code                                               as Coty_Cd
     ,'I'                                                         as Etl_Stat_Cd
     ,''                                                          as Etl_Sys_Cd
     ,''                                                          as Etl_Job
     ,''                                                          as Etl_Src
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_inst_dttm
     ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')      as etl_upd_dttm
     ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.claim_quota_model_ak_amount_list a
 inner join (select trackid as id --主键id
                   ,claimrisk --风险描述
                   ,inserttimeforhis --插入时间
                   ,operatetimeforhis --更新时间
                   ,lossapprovalid --更新时间
              from ch_zjc.clmbusi_prplktmcecheckresulttrack --凯泰铭检测结果信息轨迹表
               where checkresult = 'true'
                 and dml_type <> 'D'
              group by
                     trackid --主键id
                    ,claimrisk --风险描述
                    ,inserttimeforhis --插入时间
                    ,operatetimeforhis --更新时间
                    ,lossapprovalid --更新时间
              ) b
    on a.lossapprovalid = b.lossapprovalid
 where a.part_zone= '${part_zone}'
   and a.quota_type = '3'
"


#指标数据插入投递表
query_4="
alter table ${owner_2}.tmp_claim_quota_model_rule_ak_list_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_claim_quota_model_rule_ak_list_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_claim_quota_model_rule_ak_list_send partition(part_zone = '${part_zone}')
select
       t1.Stat_Dt
      ,t1.Regist_No
      ,t1.Loss_Aprv_No
      ,t1.Quota_Type
      ,t1.Stat_Num_Amt
      ,t1.Emp_No
      ,t1.Emp_Nm
      ,t1.Emp_Phone
      ,t1.Emp_Org_No
      ,t1.Id
      ,t1.Aprv_Ed_Dt
      ,t1.License_No
      ,t1.Inserthis_Dttm
      ,t1.Operaterhis_Dttm
      ,t1.Rule_Nm
      ,t1.Rule_Cd
      ,t1.Org_No_1
      ,t1.Org_No_2
      ,t1.Org_No_3
      ,t1.Org_No_4
      ,t1.Org_No_5
      ,t1.Org_No_6
      ,t1.Prvc_Cd
      ,t1.City_Cd
      ,t1.Coty_Cd
      ,'D' as Etl_Stat_Cd
      ,t1.Etl_Sys_Cd
      ,t1.Etl_Job
      ,t1.Etl_Src
      ,t1.etl_inst_dttm
      ,t1.etl_upd_dttm
      ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.claim_quota_model_rule_ak_list t1
left join ${owner_2}.tmp_claim_quota_model_rule_ak_list_01 t2
  on t1.Stat_Dt = t2.Stat_Dt
  and t1.quota_type = t2.quota_type
  and t1.Loss_Aprv_No = t2.Loss_Aprv_No
  and t1.Id = t2.Id
  and t1.Rule_Nm = t2.Rule_Nm
where part_zone = '${part_zone}' and t2.quota_type is null
union all
select
       t1.Stat_Dt
      ,t1.Regist_No
      ,t1.Loss_Aprv_No
      ,t1.Quota_Type
      ,t1.Stat_Num_Amt
      ,t1.Emp_No
      ,t1.Emp_Nm
      ,t1.Emp_Phone
      ,t1.Emp_Org_No
      ,t1.Id
      ,t1.Aprv_Ed_Dt
      ,t1.License_No
      ,t1.Inserthis_Dttm
      ,t1.Operaterhis_Dttm
      ,t1.Rule_Nm
      ,t1.Rule_Cd
      ,t1.Org_No_1
      ,t1.Org_No_2
      ,t1.Org_No_3
      ,t1.Org_No_4
      ,t1.Org_No_5
      ,t1.Org_No_6
      ,t1.Prvc_Cd
      ,t1.City_Cd
      ,t1.Coty_Cd
      ,t1.Etl_Stat_Cd
      ,t1.Etl_Sys_Cd
      ,t1.Etl_Job
      ,t1.Etl_Src
      ,t1.Etl_Inst_Dttm
      ,t1.Etl_Upd_Dttm
      ,t1.rowlock
from ${owner_2}.tmp_claim_quota_model_rule_ak_list_01 t1
"

#  结果表
query_10="
alter table ${owner_2}.claim_quota_model_rule_ak_list add if not exists partition(part_zone='$part_zone');
insert overwrite table ${owner_2}.claim_quota_model_rule_ak_list partition(part_zone='$part_zone')
select Stat_Dt
      ,Regist_No
      ,Loss_Aprv_No
      ,Quota_Type
      ,Stat_Num_Amt
      ,Emp_No
      ,Emp_Nm
      ,Emp_Phone
      ,Emp_Org_No
      ,Id
      ,Aprv_Ed_Dt
      ,License_No
      ,Inserthis_Dttm
      ,Operaterhis_Dttm
      ,Rule_Nm
      ,Rule_Cd
      ,Org_No_1
      ,Org_No_2
      ,Org_No_3
      ,Org_No_4
      ,Org_No_5
      ,Org_No_6
      ,Prvc_Cd
      ,City_Cd
      ,Coty_Cd
      ,Etl_Stat_Cd
      ,Etl_Sys_Cd
      ,Etl_Job
      ,Etl_Src
      ,Etl_Inst_Dttm
      ,Etl_Upd_Dttm
      ,rowlock
from ${owner_2}.tmp_claim_quota_model_rule_ak_list_01
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-A项目-锁死规则初步检出金额、清单"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-A项目-预警规则初步检出金额、清单"   ${logfile}
Insert_Append "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-K项目-初步检出金额、清单"   ${logfile}
Insert_Append "${query_3}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_10-临时表落地到主表"   ${logfile}
Insert_Partition "${query_10}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_RULE_AK_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_RULE_AK_LIST.sh"   ${logfile}
Shlog "INFO" "车物渗漏AK项目检出金额规则明细清单"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


