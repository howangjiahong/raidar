#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh
#脚本功能:      人伤反嫁接模型-人伤打假金额、清单
#编写人  :      hebinfeng
#编写日期:      2020-11-27
#修改记录:
# sh CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh -s 2020-11-26 -e 2020-11-27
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
table_tmp_1="${owner_2}.tmp_claim_quota_model_rsfjj_amount_list_1"
table_tmp_2="${owner_2}.tmp_claim_quota_model_rsfjj_amount_list_2"
table_tmp_3="${owner_2}.tmp_claim_quota_model_rsfjj_amount_list_3"
table_tmp_send="${owner_2}.tmp_claim_quota_model_rsfjj_amount_list_send"
table="${owner_2}.claim_quota_model_rsfjj_amount_list"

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

#【人伤反嫁接模型-人伤打假金额、清单（触发口径）】 报案号
query_1="
select distinct registno from (
      select registno --报案号
            ,row_number() over(partition by registno order by operatetimeforhis desc) rn --排序字段
        from ch_zjc.clmbusi_prplreversegraftruleinfo
       where  ishighrisk = '1'
       and dml_type<>'D'
      union              
       select registno  --报案号
             ,row_number() over(partition by registno order by operatetimeforhis desc) rn --排序字段
        from ch_zjc.clmbusi_prplAntiScalperGraftResult --反嫁接反黄牛预测结果表
       where dml_type<>'D' and ishighrisk = '1' and  stage like 'fjj%' --反嫁接跟踪阶段
      union 
      select registno  --报案号
            ,row_number() over(partition by registno order by operatetimeforhis desc) rn --排序字段
       from ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      where dml_type<>'D' and risklevel = 'H' and rulename like '%人伤反嫁接%'
) aa where aa.rn = 1
"


#【人伤反嫁接模型-人伤打假金额、清单（触发口径）】 个人队列
query_2="
select 
  a.registno --报案号
  ,a.vfield8 --批次号
  ,a.vfield21 --是否同意
  ,a.endtime --任务结束日期
  ,a.inbox --个人队列
  ,a.comcode
from 
    (
        select 
             registno --报案号
            ,vfield8 --批次号
            ,vfield21 --是否同意
            ,endtime --任务结束日期
            ,inbox --个人队列
            ,comcode
            ,row_number() over(partition by registno,vfield8 order by createtime desc) rn --排序字段
        from ch_zjc.clmbusi_t_edf_task 
        where tasktype in ('BranchReduceCompensateAudit','HeadReduceCompensateAudit')
        and dml_type <> 'D' 
    ) a
where a.rn = 1 
  and a.vfield21 = 'Y' --是否同意 Y同意 N不同意
  and to_date(a.endtime) <= date_sub('${currenttime}',1)
union
select 
  b.registno --报案号
  ,b.vfield8 --批次号
  ,b.vfield21 --是否同意
  ,b.endtime --任务结束日期
  ,b.inbox --个人队列
  ,b.comcode
from 
    (
        select 
             registno --报案号
            ,vfield8 --批次号
            ,vfield21 --是否同意
            ,endtime --任务结束日期
            ,inbox --个人队列
            ,comcode
            ,row_number() over(partition by registno,vfield8 order by createtime desc) rn --排序字段
        from ch_zjc.clmbusi_t_edf_taskhis 
        where tasktype in ('BranchReduceCompensateAudit','HeadReduceCompensateAudit')
        and dml_type <> 'D' 
    ) b
where b.rn = 1 
  and b.vfield21 = 'Y' --是否同意 Y同意 N不同意
  and to_date(b.endtime) <= date_sub('${currenttime}',1)
"



#【人伤反嫁接模型-人伤打假金额、清单（触发口径）】清单   1.检出金额
query_3="
select 
     date_sub(current_date,1)                        as statistic_time           -- '统计时间'
    ,a.registno                                      as registno                 -- '报案号'
    ,a.reducepay                                     as statistic_num            -- '统计值'
    ,''                                              as survey_user_code         -- '定损人代码'
    ,''                                              as survey_user_name         -- '定损人名称'
    ,a.inbox                                         as inbox                    -- '审核人代码'
    ,a.username                                      as inbox_name               -- '审核人名称'
    ,''                                              as verifyenddate            -- '核损通过日期'
    ,a.endtime                                       as endtime            -- '降赔审核通过时间'
    ,e.Rule_Nm                                       as warning_rule_name        -- '规则描述'
    ,''                                              as injured_name             -- '伤者姓名'
    ,a.mobile                                        as mobile                  -- 手机号
    ,'1'                                             as quota_type               -- '指标分类'
    ,a.comcode                                       as comcode                  -- '所属机构代码'
    ,c.levl_1_cmpn_no                                as comcode1                 -- '地区代码'
    ,c.levl_2_cmpn_no                                as comcode2                 -- '二级机构代码'
    ,c.levl_3_cmpn_no                                as comcode3                 -- '三级机构代码'
    ,c.levl_4_cmpn_no                                as comcode4                 -- '四级机构代码'
    ,c.levl_5_cmpn_no                                as comcode5                 -- '五级机构代码'
    ,c.levl_6_cmpn_no                                as comcode6                 -- '六级机构代码'
    ,d.province_code                                 as province_code            -- '行政区_省代码'
    ,d.city_code                                     as city_code                -- '行政区_市代码'
    ,d.county_code                                   as county_code              -- '行政区_区代码'
    ,''                                              as etl_stat_cd              -- '数据状态代码'
    ,''                                              as etl_sys_cd               -- '数据来源系统代码'
    ,''                                              as etl_job                  -- 'Etl脚本名'
    ,''                                              as etl_src                  -- '源表名'
    ,''                                              as etl_inst_dttm            -- '记录插入时间'
    ,''                                              as etl_upd_dttm             -- '数据更新时间'
from  
(
 select 
  t.registno
  ,t.comcode
  ,t.inbox
  ,t.endtime
  ,t.mobile
  ,t.username
  ,sum(t.reducepay) as reducepay
  from
  (
  select 
        prplreducecompensate.registno                     --报案号
        ,max(prplreducecompensate.reducepay) as reducepay --申报减损金额
        ,t_edf_task.comcode                               --承保机构代码
        ,t_edf_task.inbox                                 --员工代码
        ,t_edf_task.endtime                               --降赔审核通过时间
        ,prpduser.mobile                                  --手机号码
        ,prpduser.username                                --员工姓名
      from ${table_tmp_1} pp  
      inner join ch_zjc.clmbusi_prplreducecompensate prplreducecompensate --降赔信息表
        on pp.registno = prplreducecompensate.registno
      inner join ${table_tmp_2} t_edf_task --工作流任务表
        on prplreducecompensate.brachno = t_edf_task.vfield8
      inner join ch_zjc.clmbusi_prpduser prpduser --员工代码表
        on t_edf_task.inbox = prpduser.usercode
      where prplreducecompensate.casetypecode in ('02', '3', '003') --02车险人伤打假 3人伤打假 003车险人伤打假
        and prplreducecompensate.dml_type<>'D'
        and prpduser.dml_type<>'D'
        and prplreducecompensate.typedetailcode in ('00301','00302','00303','00304','00305','00306','00307','00308','00309','0201','0202','0203','0204','0205','0206','0207','0208','0209','301','302','303','304','305','306','307','308','309')
      group by  
        prplreducecompensate.registno      
        ,t_edf_task.comcode
        ,t_edf_task.inbox
        ,t_edf_task.endtime
        ,prpduser.mobile
        ,prpduser.username
  )t
  group by   
   t.registno
  ,t.comcode
  ,t.endtime
  ,t.inbox
  ,t.mobile
  ,t.username
)a
 inner join (select Regist_No,concat_ws('/',collect_set(Rule_Nm)) as Rule_Nm 
              from (
                    select a.Regist_No --报案号
                          ,a.Rule_Nm --规则名称
                     from ${owner_1}.claim_person_scalp_reverse_check_rule_base_info a
                      where a.Etl_Src_Cd = '2' --数据来源标识 1.反嫁接风险因子信息表 2.反黄牛介入后规则集
                        and a.ishighrisk = '1' 
                     and a.Etl_Src_Type = 'raf'
                     union 
                     select registno as regist_no
                            ,rulename as Rule_Nm
                       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02
                       where risklevel = 'H' and rulename like '%人伤反嫁接%' and flag = '1'
                     union 
                      select registno as regist_no
                            ,'此案件为嫁接高风险案件，嫁接欺诈概率>60%，请注意核实案件真实性。' as Rule_Nm
                       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02
                       where risklevel = '1' and  stage like 'fjj%' and flag = '2'
              )
             group by Regist_No
              ) e
   on a.registno = e.Regist_No
left join ${owner_2}.employee_company_structure_bussiness_A c
  on a.comcode = c.company_no 
left join ${owner_2}.dt_t_pub_policy_region_cfg d
    on a.comcode = d.org_code 

"



#【人伤反嫁接模型-人伤打假金额、清单（触发口径）】清单  分区表
query_4="
alter table ${table_tmp_send} drop if exists partition(part_zone='$delete_part_zone');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
     t1.statistic_time
    ,t1.registno
    ,t1.statistic_num
    ,t1.survey_user_code
    ,t1.survey_user_name
    ,t1.inbox
    ,t1.inbox_name
    ,t1.verifyenddate
    ,t1.endtime
    ,t1.warning_rule_name
    ,t1.injured_name
    ,t1.mobile
    ,t1.quota_type
    ,t1.comcode
    ,t1.comcode1
    ,t1.comcode2
    ,t1.comcode3
    ,t1.comcode4
    ,t1.comcode5
    ,t1.comcode6
    ,t1.province_code      --行政区_省代码
    ,t1.city_code           --行政区_市代码
    ,t1.county_code               --行政区_区代码
    ,'D' as etl_stat_cd 
    ,t1.etl_sys_cd 
    ,'CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh' as etl_job 
    ,t1.etl_src 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm 
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select * 
  from ${table}
  where part_zone = '${part_zone}'
) t1 
left join ${table_tmp_3} t2 
  on t1.registno = t2.registno 
  and t1.statistic_time = t2.statistic_time 
  and t1.quota_type = t2.quota_type 
where t2.quota_type is null
union all 
select 
     t1.statistic_time
    ,t1.registno
    ,t1.statistic_num
    ,t1.survey_user_code
    ,t1.survey_user_name
    ,t1.inbox
    ,t1.inbox_name
    ,t1.verifyenddate
    ,t1.endtime
    ,t1.warning_rule_name
    ,t1.injured_name
    ,t1.mobile
    ,t1.quota_type
    ,t1.comcode
    ,t1.comcode1
    ,t1.comcode2
    ,t1.comcode3
    ,t1.comcode4
    ,t1.comcode5
    ,t1.comcode6
    ,t1.province_code      --行政区_省代码
    ,t1.city_code           --行政区_市代码
    ,t1.county_code               --行政区_区代码
    ,'I' as etl_stat_cd 
    ,t1.etl_sys_cd 
    ,'CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh' as etl_job 
    ,t1.etl_src 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm 
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_3} t1 
;

"


#【人伤反嫁接模型-人伤打假金额、清单（触发口径）】 
query_5="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     cast( statistic_time                                         as string)  as statistic_time           -- '统计时间'
    ,cast( registno                                               as string)  as registno                 -- '报案号'
    ,cast( statistic_num                                          as string)  as statistic_num            
    ,cast( survey_user_code                                       as string)  as survey_user_code         -- '定损人代码'
    ,cast( survey_user_name                                       as string)  as survey_user_name         -- '定损人名称'
    ,cast( inbox                                       as string)  as inbox
    ,cast( inbox_name                                       as string)  as inbox_name
    ,cast( verifyenddate                                          as string)  as verifyenddate            -- '核损通过日期'
    ,cast( endtime                                          as string)  as endtime
    ,cast( warning_rule_name                                as string)  as warning_rule_name        -- '规则描述'
    ,cast( injured_name                                           as string)  as injured_name             -- '伤者姓名'
    ,cast( mobile                                                 as string)  as mobile             -- '手机号'
    ,cast( quota_type                                             as string)  as quota_type               -- '指标分类'
    ,cast( comcode                                                as string)  as comcode                  -- '所属机构代码'
    ,cast( comcode1                                               as string)  as comcode1                 -- '地区代码'
    ,cast( comcode2                                               as string)  as comcode2                 -- '二级机构代码'
    ,cast( comcode3                                               as string)  as comcode3                 -- '三级机构代码'
    ,cast( comcode4                                               as string)  as comcode4                 -- '四级机构代码'
    ,cast( comcode5                                               as string)  as comcode5                 -- '五级机构代码'
    ,cast( comcode6                                               as string)  as comcode6                 -- '六级机构代码'
    ,cast( province_code                                          as string)  as province_code            -- '行政区_省代码'
    ,cast( city_code                                              as string)  as city_code                -- '行政区_市代码'
    ,cast( county_code                                            as string)  as county_code              -- '行政区_区代码'
    ,cast( 'I'                                                    as string)  as etl_stat_cd              -- '数据状态代码'
    ,cast( ''                                                     as string)  as etl_sys_cd               -- '数据来源系统代码'
    ,cast( 'CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh'                      as string)  as etl_job                  -- 'Etl脚本名'
    ,cast( ''                                                     as string)  as etl_src                  -- '源表名'
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm            -- '记录插入时间'
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm             -- '数据更新时间'
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_3}
;

"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}


#装配QUERY到SP函数
Shlog "INFO" "query_1-人伤打假金额、清单数据插入临时表 报案号"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-人伤打假金额、清单数据插入临时表 个人队列"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-人伤打假金额、清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_3}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-人伤打假金额、清单数据插入 投递表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_5-人伤打假金额、清单数据插入分区表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_RSFJJ_AMOUNT_LIST.sh"   ${logfile}
Shlog "INFO" "人伤打假金额、清单"   ${logfile}


Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


