#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_01.sh
#脚本功能:      智慧理赔风险与流程监控-业务类指标信息数据
#编写人  :      jiangdexiang
#编写日期:      2020-09-22 初次编写的日期           
#修改记录:                  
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
#sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`
part_zone=${v_end_date//-/}
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库
#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_zyy="${owner_2}.tmp_claim_quota_business_01"
tmp_table_zyy_02="${owner_2}.tmp_claim_quota_business_02"
tmp_table_part="${owner_2}.tmp_claim_quota_business_01_part"
tmp_table_send="${owner_2}.tmp_claim_quota_business_01_send"
table="${owner_2}.claim_quota_business_01"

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
v_year_first=`get_year_first $v_beg_date`   ##年初
##v_month_first_lstm=`get_lastmonth_first $v_beg_date` ##上月初
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
##v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################
    
#############################
# SQL语句赋值
#############################
#说明query功能

# 创建临时表
query_01="
select 
      inbox,
      tasktype,
      registno,
      businesskey,
      isphonestraight,
      endtime
from (
      select inbox,
             tasktype,
             registno,
             businesskey,
             isphonestraight,
             endtime,
             row_number() over(partition by businesskey order by endtime desc) rn 
        from ch_zjc.clmbusi_t_edf_task --工作流任务表
       where tasktype = 'CarLossApproval'
       and isphonestraight <> '1'
       and dml_type<>'D'
       and to_date(endtime) = date_sub('${currenttime}', 1)
       union 
       select inbox,
              tasktype,
              registno,
              businesskey,
              isphonestraight,
              endtime,
              row_number() over(partition by businesskey order by endtime desc) rn
        from ch_zjc.clmbusi_t_edf_taskhis --任务归档表
       where tasktype = 'CarLossApproval'
       and isphonestraight <> '1'
       and dml_type<>'D'
       and to_date(endtime) = date_sub('${currenttime}', 1)
       ) aa
where aa.rn =1       
"
query_02="
drop table if exists ${owner_2}.tmp_claim_quota_business_01_300_current;
create table ${owner_2}.tmp_claim_quota_business_01_300_current as
select itemid from (
          select itemid,sum(sumverifyloss) as sumverifyloss
            from ${owner_1}.claim_car_loss_approval t
           where t.verifyflag in ('1', '3') -- 核损标志
             and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY')
             and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
           group by itemid
     ) a where sumverifyloss > 300;

drop table if exists ${owner_2}.tmp_claim_quota_business_01_300_lastyear;
create table ${owner_2}.tmp_claim_quota_business_01_300_lastyear as
select itemid from (
          select itemid,sum(sumverifyloss) as sumverifyloss
            from ${owner_1}.claim_car_loss_approval t
           where t.verifyflag in ('1', '3') -- 核损标志
             and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
             and to_date(t.verifyenddate) <= add_months(date_sub('${currenttime}',1),-12)
           group by itemid
     ) a where sumverifyloss > 300
"

#--核损通过金额(车)
#--核损通过金额(财)
#核损完成任务数（财）
#--责任赔款
query_1="
select 'ZHLP_0132' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       sum(sumverifyloss) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_current b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode

union all 

select 'ZHLP_0133' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       sum(sumverifyloss) as statistic_num,
       t.certa_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
--   and part_zone='${part_zone}'
group by t.certa_comcode

union all 

select 'ZHLP_0208' as quota_code
      ,'' as quota_code_name
      ,last_day(date_sub('${currenttime}',1)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
  -- and part_zone='${part_zone}'
group by t.certa_comcode

union all 

select 'M2036' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       sum(sumdutypaid) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t
 where 
 to_date(t.endcasedate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.endcasedate) <= date_sub('${currenttime}',1)
   and recase_status = '0'
   and itemid_flag = '1'
   and damageflag = 'BI'
 --  and part_zone='${part_zone}'
   and responsibility_index > 10000 
group by check_comcode

"

#--责任指数下责任赔款
#--核损通过工时数
#--核损通过任务数（工时）
#--线上成功处理的案件
query_2="
select 'M2026' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       cast(sum(responsibility_index) as double) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t
 where 
 to_date(t.endcasedate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.endcasedate) <= date_sub('${currenttime}',1)
   and recase_status = '0'
   and itemid_flag = '1'
   and damageflag = 'BI'
   and responsibility_index > 10000 
 --  and part_zone='${part_zone}'
group by check_comcode

union all 

select 'ZHLP_0068' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       cast(sum(nvl(summanhourfee,0))-sum(nvl(summaterialfee,0)) as double) as statistic_num,
       t.certa_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where summanhourfee > 0
   and t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
group by t.certa_comcode

union all 

select 'ZHLP_0069' as quota_code
      ,'' as quota_code_name
      ,last_day(date_sub('${currenttime}',1)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where summanhourfee > 0
   and t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
group by t.certa_comcode

union all 

select 'ZHLP_0070' as quota_code,
       '' as quota_code_name,
       date_sub('${currenttime}', 1) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
 where t.check_endtime is not null
   and t.check_phone_straight = '1'
   and to_date(t.check_endtime) = date_sub('${currenttime}', 1) --查勘完成时间
 --  and part_zone='${part_zone}'
 group by t.policy_comcode
"

#--线上改派到线下的案件
#--线上案件数
#---报案件数（调度口径）
#--移动工具全流程处理案件
query_3="
select 'ZHLP_0071' as quota_code,
       '' as quota_code_name,
       to_date(t.check_schedule_endtime) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
   inner join (select registno,dml_type,concat_ws(' ',substr(reportdate,1,10), reporthour) as reportdatehour
   from ch_zjc.clmbusi_prplregist) prplregist
   on prplregist.registno = t.registno
 where t.check_schedule_endtime is not null
   and t.check_schedule_phone_straight = '1'
   and to_date(t.check_schedule_endtime) = date_sub('${currenttime}', 1)--查勘完成时间
--   and part_zone='${part_zone}'
   and prplregist.reportdatehour >= date_format(date_sub('${currenttime}', 2),'yyyy-MM-dd 23:30:00') 
   and prplregist.reportdatehour <= date_format(date_sub('${currenttime}', 1),'yyyy-MM-dd 23:30:00')
   and prplregist.dml_type <> 'D' 
group by to_date(t.check_schedule_endtime), t.policy_comcode

union all 

select 'ZHLP_0072' as quota_code,
       '' as quota_code_name,
       to_date(t.check_schedule_endtime) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
   inner join (select registno,dml_type,concat_ws(' ',substr(reportdate,1,10), reporthour) as reportdatehour
   from ch_zjc.clmbusi_prplregist) prplregist
   on prplregist.registno = t.registno
 where t.check_schedule_endtime is not null
   and t.check_schedule_phone_straight = '1'
   and to_date(t.check_schedule_endtime) = date_sub('${currenttime}', 1)--查勘完成时间
 --  and part_zone='${part_zone}'
   and prplregist.reportdatehour >= date_format(date_sub('${currenttime}', 2),'yyyy-MM-dd 23:30:00') 
   and prplregist.reportdatehour <= date_format(date_sub('${currenttime}', 1),'yyyy-MM-dd 23:30:00')
   and prplregist.dml_type <> 'D' 
group by to_date(t.check_schedule_endtime), t.policy_comcode

union all

select 'ZHLP_0073' as quota_code,
       '' as quota_code_name,
       to_date(t.check_schedule_stint_endtime) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
   inner join (select registno,dml_type,concat_ws(' ',substr(reportdate,1,10), reporthour) as reportdatehour
   from ch_zjc.clmbusi_prplregist) prplregist
   on prplregist.registno = t.registno
 where t.check_schedule_stint_endtime is not null
   and to_date(t.check_schedule_stint_endtime) = date_sub('${currenttime}', 1)--查勘完成时间
 --  and part_zone='${part_zone}'
   and prplregist.reportdatehour >= date_format(date_sub('${currenttime}', 2),'yyyy-MM-dd 23:30:00') 
   and prplregist.reportdatehour <= date_format(date_sub('${currenttime}', 1),'yyyy-MM-dd 23:30:00')
   and prplregist.dml_type <> 'D' 
group by to_date(t.check_schedule_stint_endtime), t.policy_comcode     -- 2021-04-12 指标修改，恢复原逻辑



union all 

select 'ZHLP_0248' as quota_code,
       '' as quota_code_name,
       to_date(t.settled_clm_unrecase_dttm) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
 where t.settled_clm_unrecase_dttm is not null
  -- and part_zone='${part_zone}'
   and to_date(t.settled_clm_unrecase_dttm) = date_sub('${currenttime}', 1)--查勘完成时间
group by to_date(t.settled_clm_unrecase_dttm), t.policy_comcode      -- 2021-04-12 指标修改，新增指标逻辑  

union all 

select 'ZHLP_0074' as quota_code,
       '' as quota_code_name,
       to_date(t1.endcasedate) as statistic_time,
       count(1) as statistic_num,
       t1.check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t1,${owner_1}.claim_regist_base_info t2   
 where t1.registno = t2.registno
   and t2.check_submit_app = '1' --查勘使用APP提交 1是 0否
   and t2.compensate_submit_app = '1'  --理算使用APP提交 1是 0否
   and to_date(t1.endcasedate) = date_sub('${currenttime}', 1)
 --  and t1.part_zone='${part_zone}'
 --  and t2.part_zone='${part_zone}'
 group by t1.check_comcode, to_date(t1.endcasedate)
"

#--结案件数
#--移动app查勘任务提交量
#--查勘完成任务数（线下）
#--移动app定损任务提交量
query_4="
select 'M2005' as quota_code,
       '' as quota_code_name,
       to_date(t.endcasedate) as statistic_time,
       count(1) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t
 where to_date(t.endcasedate) = date_sub('${currenttime}', 1)
    and isphonestraight='0'
 --  and part_zone='${part_zone}'
group by check_comcode, to_date(t.endcasedate)

union all 

select 'ZHLP_0076' as quota_code,
       '' as quota_code_name,
       to_date(t.check_endtime_survery) as statistic_time,
       count(1) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
 where t.check_submit_app = '1' --否移动APP提交  1 是   空和0不是
   and t.check_phone_straight_survery <> '1'
   and to_date(t.check_endtime_survery) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
group by to_date(t.check_endtime_survery), t.check_comcode

union all 

select 'ZHLP_0077' as quota_code
      ,'' as quota_code_name
      ,to_date(t.check_endtime_survery) as statistic_time
      ,count(1) as statistic_num 
      ,check_comcode as comcode
      ,current_timestamp  as  crt_time 
  from ${owner_1}.claim_regist_base_info t 
 where t.check_phone_straight_survery<>'1' 
   and to_date(t.check_endtime_survery) = date_sub('${currenttime}', 1)
   and t.check_submit_app in ('1','0')
 --  and part_zone='${part_zone}'
group by to_date(t.check_endtime_survery),t.check_comcode

union all 

select 'ZHLP_0078' as quota_code
      ,'' as quota_code_name
      ,to_date(t2.endtime) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
    inner join ${owner_2}.tmp_claim_quota_business_02 t2
       on t.lossapprovalid = t2.businesskey
 where t.isphonestraight = '0' -- 是否电话直赔:0 否、1 是 
   and t.lossapprovaltype = '3' --否移动APP提交  1 是   空和0不是
 --  and part_zone='${part_zone}'
 group by t.certa_comcode,to_date(t2.endtime)
"

#--定损完成任务数（线上）
#--自动核损通过任务数（人）
#--自动核损通过任务数（车）
#--自动核损通过任务数（财）
query_5="
select 'ZHLP_0079' as quota_code
      ,'' as quota_code_name
      ,to_date(t2.endtime) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
    inner join ${owner_2}.tmp_claim_quota_business_02 t2
       on t.lossapprovalid = t2.businesskey
 where t.isphonestraight = '0' -- 是否电话直赔:0 否、1 是
    and nvl(t.isphonestraight,'') <> ''
 --  and part_zone='${part_zone}'
 group by t.certa_comcode,to_date(t2.endtime)

union all 

select 'ZHLP_0080' as quota_code
      ,'' as quota_code_name
      ,to_date(t.verifyenddate) as statistic_time
      ,count(1) as statistic_num
      ,t.policy_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_person_loss_approval t
 where t.verifyflag = '3'   --核损状态  3自动核损通过
   and to_date(t.verifyenddate) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
 group by t.policy_comcode,to_date(t.verifyenddate)

union all 

select 'ZHLP_0082' as quota_code
      ,'' as quota_code_name
      ,to_date(t.verifyenddate) as statistic_time
      ,count(1) as statistic_num
      ,t.policy_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag = '3'   --核损状态  3自动核损通过
   and to_date(t.verifyenddate) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
 group by t.policy_comcode,to_date(t.verifyenddate)

union all 

select 'ZHLP_0084' as quota_code
      ,'' as quota_code_name
      ,to_date(t.verifyenddate) as statistic_time
      ,count(1) as statistic_num
      ,t.policy_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag = '3'   --核损状态  3自动核损通过
   and to_date(t.verifyenddate) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
 group by t.policy_comcode,to_date(t.verifyenddate)
"

#--自动理算通过案件数
#--理算通过案件数
#--分子： 自动核赔通过的案件数
#--分母： 核赔通过任务数  CLAIM_QUOTA_BUSINESS_01
query_6="
select 'ZHLP_0087' as quota_code,
       '' as quota_code_name,
       to_date(first_compensate_date) as statistic_time,
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
 where t.isdoautocompensate = '1' --是否做自动理算:0 否、1 是
   and to_date(t.first_compensate_date) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
 group by  to_date(first_compensate_date), 
  t.policy_comcode 

union all 

select 'ZHLP_0088' as quota_code,
       '' as quota_code_name,
       to_date(first_compensate_date) as statistic_time, 
       count(1) as statistic_num,
       policy_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_regist_base_info t
   where to_date(t.first_compensate_date) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}' 
 group by to_date(first_compensate_date), t.policy_comcode

union all 

select 'ZHLP_0089' as quota_code 
      ,'' as quota_code_name
      ,to_date(t.auto_underwriteenddate) as statistic_time
      ,count(1) as statistic_num 
      ,policy_comcode as comcode
      ,current_timestamp  as  crt_time 
from ${owner_1}.claim_regist_base_info t
where t.auto_underwriteflag='1' --核赔标志 1核赔自动通过
   and to_date(t.auto_underwriteenddate) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
group by to_date(t.auto_underwriteenddate),t.policy_comcode

union all 

select 'ZHLP_0090' as quota_code 
      ,'' as quota_code_name 
      ,to_date(t.underwriteenddate) as statistic_time
      ,count(1) as statistic_num 
      ,policy_comcode as comcode 
      ,current_timestamp  as  crt_time 
from ${owner_1}.claim_regist_base_info t 
where t.underwriteflag = '1' --核赔标志 1核赔通过
   and to_date(t.underwriteenddate) = date_sub('${currenttime}', 1)
 --     and part_zone='${part_zone}'
group by to_date(t.underwriteenddate),t.policy_comcode
"

#--核损通过任务数（财）（当日）
#--核损完成任务数（车） 
#--责任赔款 去年环比
#--责任指数下责任赔款 去年环比
query_7="
select 'ZHLP_0211' as quota_code
      ,'' as quota_code_name
      ,to_date(t.verifyenddate) as statistic_time
      ,count(1) as statistic_num
      ,t.policy_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag in ('1','3')   --核损状态  核损通过
   and to_date(t.verifyenddate) = date_sub('${currenttime}', 1)
 --  and part_zone='${part_zone}'
 group by t.policy_comcode,to_date(t.verifyenddate)

union all 

select 'ZHLP_0207' as quota_code
      ,'' as quota_code_name
      ,last_day(date_sub('${currenttime}',1)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_current b
        on t.itemid = b.itemid
 where t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and nvl(certa_comcode,'') != ''
 group by t.certa_comcode

union all 

select 'M2036' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       sum(sumdutypaid) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t
  where to_date(t.endcasedate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.endcasedate)<= add_months(date_sub('${currenttime}',1),-12)
   and recase_status = '0'
   and itemid_flag = '1'
   and damageflag = 'BI'
--   and part_zone='${part_zone}'
   and responsibility_index > 10000 
 group by check_comcode

union all 

select 'M2026' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       sum(responsibility_index) as statistic_num,
       check_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_claimno_base_info t
  where to_date(t.endcasedate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.endcasedate)<= add_months(date_sub('${currenttime}',1),-12)
   and recase_status = '0'
   and itemid_flag = '1'
   and damageflag = 'BI'
   and responsibility_index > 10000 
 --  and part_zone='${part_zone}'
 group by check_comcode
"

#--核损通过工时数 去年环比
#--核损通过任务数（工时） 去年环比
#--核损通过金额(车) 去年环比
#--核损通过金额(财) 去年环比
query_8="
select 'ZHLP_0068' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       cast(sum(nvl(summanhourfee,0))-sum(nvl(summaterialfee,0)) as double) as statistic_num,
       t.certa_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where summanhourfee > 0
   and t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
 group by t.certa_comcode
union all 

select 'ZHLP_0069' as quota_code
      ,'' as quota_code_name
      ,last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where summanhourfee > 0
   and t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
 group by t.certa_comcode
union all 

select 'ZHLP_0132' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       sum(sumverifyloss) as statistic_num,
       t.certa_comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_lastyear b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and nvl(certa_comcode,'') != ''
 group by t.certa_comcode
union all 

select 'ZHLP_0133' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       sum(sumverifyloss) as statistic_num,
       t.certa_comcode as comcode,
       current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
--   and part_zone='${part_zone}'
 group by t.certa_comcode
" 

#--核损完成任务数（财） 去年环比
#--核损完成任务数（车） 去年环比
#--可修复占比
query_9="
select 'ZHLP_0208' as quota_code
      ,'' as quota_code_name
      ,last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_prop_loss_approval t
 where t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
--   and part_zone='${part_zone}'
 group by t.certa_comcode
union all 

select 'ZHLP_0207' as quota_code
      ,'' as quota_code_name
      ,last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time
      ,count(1) as statistic_num
      ,t.certa_comcode as comcode
      ,current_timestamp  as  crt_time
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_lastyear b
        on t.itemid = b.itemid
 where t.verifyflag in ('1','3')  --核损状态  核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and nvl(certa_comcode,'') != ''
 group by t.certa_comcode
union all 

select 'ZHLP_0065'                                         as quota_code
      ,''                                                  as quota_code_name
      ,last_day(date_sub('${currenttime}',1))                  as statistic_time
      ,sum(t.target_value)/count(t.usercode)               as statistic_num
      ,t.comcode                                           as comcode
      ,current_timestamp                                   as crt_time
from 
(
   select 
   a.target_value,
   a.usercode,
   b.username,
   b.comcode
  from ${owner_2}.dt_dim_targetdata_load a
  inner join ch_zjc.clmbusi_prpduser b
    on a.usercode = b.usercode
  where substr(a.datadate,1,6) in 
             (select max(substr(datadate,1,6)) as datamount 
                     from ${owner_2}.dt_dim_targetdata_load 
                      where target_code='ZHLP_0065') 
     and target_code='ZHLP_0065'
) t
group by t.comcode

union all

select 'ZHLP_0065'                                         as quota_code
      ,''                                                  as quota_code_name
      ,last_day(add_months(date_sub('${currenttime}',1),-1)) as statistic_time
      ,sum(t.target_value)/count(t.usercode)               as statistic_num
      ,t.comcode                                           as comcode
      ,current_timestamp                                   as crt_time
from 
(
   select 
   a.target_value,
   a.usercode,
   b.username,
   b.comcode
  from ${owner_2}.dt_dim_targetdata_load a
  inner join ch_zjc.clmbusi_prpduser b
    on a.usercode = b.usercode
  where substr(a.datadate,1,6) in 
             (select max(substr(datadate,1,6)) as datamount 
                     from ${owner_2}.dt_dim_targetdata_load 
                      where target_code='ZHLP_0065') 
     and target_code='ZHLP_0065'
) t
group by t.comcode
"

#核损通过金额（车）（当年）（损失标的口径） ZHLP_0218
#核损通过任务数（车）（当年）（损失标的口径） ZHLP_0219
#核损通过工时数（损失标的口径）（当年） ZHLP_0221
#核损通过任务数（工时）（当年）（损失标的口径） ZHLP_0221
query_13="
select 'ZHLP_0221' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       cast(sum(nvl(summanhourfee,0))-sum(nvl(summaterialfee,0)) as double) as statistic_num,
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
   and nvl(certa_comcode,'') != ''
   and summanhourfee >0
group by t.certa_comcode

union all

select 'ZHLP_0222' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       count(distinct itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
   and nvl(certa_comcode,'') != ''
   and summanhourfee >0
group by t.certa_comcode

union all

select 'ZHLP_0218' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       sum(sumverifyloss) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_current b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode

union all

select 'ZHLP_0219' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       count(distinct t.itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_current b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode
"

#核损通过金额（车）（同年）（损失标的口径） ZHLP_0218
#核损通过任务数（车）（同年）（损失标的口径） ZHLP_0219
#核损通过工时数（损失标的口径）（同年） ZHLP_0221
#核损通过任务数（工时）（同年）（损失标的口径） ZHLP_0221
query_14="
select 'ZHLP_0221' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       cast(sum(nvl(summanhourfee,0))-sum(nvl(summaterialfee,0)) as double) as statistic_num,
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
   and nvl(certa_comcode,'') != ''
   and summanhourfee >0
group by t.certa_comcode

union all

select 'ZHLP_0222' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       count(distinct itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
--   and part_zone='${part_zone}'
   and nvl(certa_comcode,'') != ''
   and summanhourfee >0
group by t.certa_comcode

union all

select 'ZHLP_0218' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       sum(sumverifyloss) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_lastyear b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode

union all

select 'ZHLP_0219' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       count(distinct t.itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval t
  inner join ${owner_2}.tmp_claim_quota_business_01_300_lastyear b
        on t.itemid = b.itemid
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode
"

#当年/同年-可修复配件项目(剔除外修项目后即为可修复配件项目)
#当年/同年-配件项目(只取点选的)
#当年/同年-工时项(只取点选的,只取钣金项目)
query_15="
select 'ZHLP_0227' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       count(kxf_component) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode

union all

select 'ZHLP_0228' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       count(originalcode) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode

union all

select 'ZHLP_0229' as quota_code,
       '' as quota_code_name,
       last_day(date_sub('${currenttime}',1)) as statistic_time,
       count(gs_carrepair) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode

union all 

select 'ZHLP_0227' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       count(kxf_component) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode

union all

select 'ZHLP_0228' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       count(originalcode) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode

union all

select 'ZHLP_0229' as quota_code,
       '' as quota_code_name,
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,
       count(gs_carrepair) as statistic_num,
       t.comcode as comcode,
       current_timestamp  as crt_time
  from ${owner_1}.claim_prpl_car_repair t
 where to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
 --  and part_zone='${part_zone}'
   and nvl(comcode,'') != ''
group by t.comcode
"

#当日线上案件占比（分子）（结案口径）
#当日移动app理算提交率_分子 ZHLP_0234 
#当日移动app理算提交率_分母 ZHLP_0235
#当日移动app定损使用率_分子 ZHLP_0231
#当日移动app定损使用率_分母 ZHLP_0232
query_16="
select  
    'ZHLP_0224'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,COUNT(1)                                           as  statistic_num
    ,policy_comcode                                      as  comcode
    ,current_timestamp                                       as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where t.isphonestraight = '1'
-- and t.part_zone = ${part_zone}  
 and (to_date(t.compensate_endcasedate) = date_sub('${currenttime}',1)  or to_date(t.canceldate) = date_sub('${currenttime}',1))
 group by policy_comcode
 
 union all
 
select  
    'ZHLP_0234'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,COUNT(1)                                           as  statistic_num
    ,check_comcode                                      as  comcode
    ,current_timestamp                                  as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.endtimeli) = date_sub('${currenttime}',1) 
  -- and t.part_zone = ${part_zone} 
   and t.iscanautocompensate = '1'
   and t.isnewappsubmitcompensate = '1'
   and t.sumclaim > 0
   and t.sumclaim < 10000
 group by check_comcode
 
union all

select  
    'ZHLP_0235'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,COUNT(1)                                           as  statistic_num
    ,check_comcode                                      as  comcode
    ,current_timestamp                                  as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.endtimeli) = date_sub('${currenttime}',1) 
 --  and t.part_zone = ${part_zone} 
   and t.iscanautocompensate = '1'
   and t.sumclaim > 0
   and t.sumclaim < 10000
 group by check_comcode

union all
 
select  
    'ZHLP_0231'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,count(1)                                           as  statistic_num
    ,track_certa_comcode                                as  comcode
    ,current_timestamp                                  as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where to_date(t.track_lossapprovalenddate) = date_sub('${currenttime}',1)  
 --  and t.part_zone = ${part_zone}
   and (t.firstlossapproval_amount >0 and t.firstlossapproval_amount<5000)
   and (t.first_pjshuliang >=0 and t.first_pjshuliang <=10)
   and t.track_lossapprovaltype = '3'
 group by comcode

union all
 
select  
    'ZHLP_0232'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,count(1)                                           as  statistic_num
    ,track_certa_comcode                                as  comcode
    ,current_timestamp                                  as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where to_date(t.track_lossapprovalenddate) = date_sub('${currenttime}',1) 
 --  and t.part_zone = ${part_zone} 
   and (t.firstlossapproval_amount >0 and t.firstlossapproval_amount<5000)
   and (t.first_pjshuliang >=0 and t.first_pjshuliang <=10)
 group by comcode
"


# 指标数据插入分区临时表
query_10="
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
       t1.statistic_num,
       t1.comcode as comcode,
       t2.levl_1_cmpn_no as comcode1,
       t2.levl_2_cmpn_no as comcode2,
       t2.levl_3_cmpn_no as comcode3,
       t2.levl_4_cmpn_no as comcode4,
       t2.levl_5_cmpn_no as comcode5,
       t2.levl_6_cmpn_no as comcode6,
       t3.province_code,     --行政区_省代码
       t3.city_code,          --行政区_市代码
       t3.county_code ,             --行政区_区代码
       date_format(t1.crt_time, 'yyyy-MM-dd HH:mm:ss') as crt_time,
       'I' as etl_stat_cd,
       '' as etl_sys_cd,
       'CLAIM_QUOTA_BUSINESS_01.sh' as etl_job,
       '' as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_zyy} t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
"

#指标数据插入投递表
query_11="
alter table ${tmp_table_send} drop if exists partition(part_zone='$delete_part_zone');
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
       t1.statistic_num,
       t1.comcode,
       t1.comcode1,
       t1.comcode2,
       t1.comcode3,
       t1.comcode4,
       t1.comcode5,
       t1.comcode6,
       t1.province_code,     --行政区_省代码
       t1.city_code,          --行政区_市代码
       t1.county_code ,             --行政区_区代码
       t1.crt_time,
       'D' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select quota_code,quota_code_name,statistic_time,statistic_num,comcode
        ,comcode1,comcode2,comcode3,comcode4,comcode5,comcode6,province_code
        ,city_code,county_code,crt_time,etl_stat_cd,etl_sys_cd,etl_job
        ,etl_src,etl_inst_dttm,etl_upd_dttm,rowlock 
  from ${table} 
  where part_zone = replace(date_sub('${currenttime}',1),'-','')
  and 
  ( statistic_time in (last_day(date_sub('${currenttime}',1)), last_day(add_months(date_sub('${currenttime}',1),-12)))
   or 
    ( statistic_time in (last_day(add_months(date_sub('${currenttime}',1),-1))) and quota_code = 'ZHLP_0065' )
  )
) t1 
left join ${tmp_table_part}  t2 
  on t1.quota_code = t2.quota_code 
  and t1.statistic_time = t2.statistic_time 
  and t1.comcode = t2.comcode 
where t2.quota_code is null
union all 
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
       t1.statistic_num,
       t1.comcode,
       t1.comcode1,
       t1.comcode2,
       t1.comcode3,
       t1.comcode4,
       t1.comcode5,
       t1.comcode6,
       t1.province_code,     --行政区_省代码
       t1.city_code,          --行政区_市代码
       t1.county_code ,             --行政区_区代码
       t1.crt_time,
       'D' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select quota_code,quota_code_name,statistic_time,statistic_num,comcode
        ,comcode1,comcode2,comcode3,comcode4,comcode5,comcode6,province_code
        ,city_code,county_code,crt_time,etl_stat_cd,etl_sys_cd,etl_job
        ,etl_src,etl_inst_dttm,etl_upd_dttm,rowlock 
  from ${table} 
  where part_zone = '${part_zone}'
) t1 
left join ${tmp_table_part} t2 
  on t1.quota_code = t2.quota_code 
  and t1.statistic_time = t2.statistic_time 
  and t1.comcode = t2.comcode 
where t2.quota_code is null
union all 
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
       t1.statistic_num,
       t1.comcode,
       t1.comcode1,
       t1.comcode2,
       t1.comcode3,
       t1.comcode4,
       t1.comcode5,
       t1.comcode6,
       t1.province_code,     --行政区_省代码
       t1.city_code,          --行政区_市代码
       t1.county_code ,             --行政区_区代码
       t1.crt_time,
       'I' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_part} t1 
"


#  指标数据插入分区表
query_12="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
select quota_code,
       quota_code_name,
       statistic_time,
       statistic_num,
       comcode,
       comcode1,
       comcode2,
       comcode3,
       comcode4,
       comcode5,
       comcode6,
       province_code,     --行政区_省代码
       city_code,          --行政区_市代码
       county_code ,             --行政区_区代码
       crt_time,
       etl_stat_cd,
       etl_sys_cd,
       etl_job,
       etl_src,
       etl_inst_dttm,
       etl_upd_dttm,
       rowlock
from ${tmp_table_part}
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_01-为078/079生成临时表"   ${logfile}
Insert_Overwrite "${query_01}" "${tmp_table_zyy_02}" "${logfile}" "${source_para}"

Insert_Partition "${query_02}" "${logfile}" "${table}" "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-指标-ZHLP_0132，当年-核损通过金额(车) 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0133，当年-核损通过金额(财) 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0208，当年-核损完成任务数(财) 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-M2036，当日-责任赔款 数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标-M2026，当日-责任指数下责任赔款 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0068，当年-核损通过工时数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0069，当年-核损通过任务数（工时） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0070，当日-线上成功处理的案件 数据插入临时表"   ${logfile}
Insert_Append "${query_2}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-指标-ZHLP_0071，当日-线上改派到线下的案件 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0072，当日-线上案件数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0073，当日-报案件数（调度口径） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0074，当日-移动工具全流程处理案件 数据插入临时表"   ${logfile}
Insert_Append "${query_3}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-指标-M2005，当日-结案件数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0076，当日-移动app查勘任务提交量 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0077  当日-查勘完成任务数（线下） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0078 当日-移动app定损任务提交量 数据插入临时表"   ${logfile}
Insert_Append "${query_4}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-指标-ZHLP_0079 当日-定损完成任务数（线上） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0080 当日-自动核损通过任务数（人） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0082 当日-自动核损通过任务数（车） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0084 当日-自动核损通过任务数（财） 数据插入临时表"   ${logfile}
Insert_Append "${query_5}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-指标-ZHLP_0087 当日-自动理算通过案件数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0088 当日-理算通过案件数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0089 当日-自动核赔通过的案件数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0090 当日-核赔通过任务数 数据插入临时表"   ${logfile}
Insert_Append "${query_6}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-指标-ZHLP_0211 当日-核损通过任务数（财） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0207 当年-核损完成任务数（车） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-M2036 同年-责任赔款 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-M2026 同年-责任指数下责任赔款 数据插入临时表"   ${logfile}
Insert_Append "${query_7}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_8-指标-ZHLP_0068 同年-核损通过工时数 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0069 同年-核损通过任务数（工时） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0132 同年-核损通过金额(车) 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0133 同年-核损通过金额(财) 数据插入临时表"   ${logfile}
Insert_Append "${query_8}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_9-指标-ZHLP_0208 同年-核损完成任务数（财） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0207 同年-核损完成任务数（车） 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0065  当月-数据 数据插入临时表"   ${logfile}
Insert_Append "${query_9}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_13-核损通过金额（车）（当年）（损失标的口径） ZHLP_0218"   ${logfile}
Shlog "INFO" "        核损通过任务数（车）（当年）（损失标的口径） ZHLP_0219"   ${logfile}
Shlog "INFO" "        核损通过工时数（损失标的口径）（当年） ZHLP_0221"   ${logfile}
Shlog "INFO" "        核损通过任务数（工时）（当年）（损失标的口径） ZHLP_0222"   ${logfile}
Insert_Append "${query_13}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_14-核损通过金额（车）（同年）（损失标的口径） ZHLP_0218"   ${logfile}
Shlog "INFO" "        核损通过任务数（车）（同年）（损失标的口径） ZHLP_0219"   ${logfile}
Shlog "INFO" "        核损通过工时数（损失标的口径）（同年） ZHLP_0221"   ${logfile}
Shlog "INFO" "        核损通过任务数（工时）（同年）（损失标的口径） ZHLP_0222"   ${logfile}
Insert_Append "${query_14}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_15-指标-ZHLP_0227，当年/同年-可修复配件项目(剔除外修项目后即为可修复配件项目)"   ${logfile}
Shlog "INFO" "         指标-ZHLP_0228，当年/同年-配件项目(只取点选的)"   ${logfile}
Shlog "INFO" "         指标-ZHLP_0229，当年/同年-工时项(只取点选的,只取钣金项目)"   ${logfile}
Insert_Append "${query_15}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_16-指标-ZHLP_0224 当日线上案件占比（分子）（结案口径）"   ${logfile}
Shlog "INFO" "         指标-ZHLP_0234 当日移动app理算提交率_分子 "   ${logfile}
Shlog "INFO" "         指标-ZHLP_0235 当日移动app理算提交率_分母 "   ${logfile}
Shlog "INFO" "         指标-ZHLP_0231 当日移动app定损使用率_分子 "   ${logfile}
Shlog "INFO" "         指标-ZHLP_0232 当日移动app定损使用率_分母 "   ${logfile}
Insert_Append "${query_16}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_10}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${tmp_table_send}" "${source_para}"


Shlog "INFO" "query_12-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_12}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_01" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_BUSINESS_01.sh"   ${logfile}
Shlog "INFO" "智慧理赔风险与流程监控-业务类指标信息数据"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

