#!/bin/bash
###############################################################################
#脚本名称:      ClAIM_PERSON_FSL_BASE_INFO.sh
#脚本功能:      人伤防渗漏基础数据
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh ClAIM_PERSON_FSL_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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

delete_part_zone=`date -d "$v_end_date -7 day" +%Y%m%d`

part_zone=${v_end_date//-/}
currenttime=${v_end_date}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #主题层库

#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table="${owner_1}.TEMP_ClAIM_PERSON_FSL_BASE_INFO"
table="${owner_1}.ClAIM_PERSON_FSL_BASE_INFO"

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
query_1="
drop table if exists ${owner_1}.tmp_FSL_node_info;
create table if not exists ${owner_1}.tmp_FSL_node_info as 
SELECT t.REGISTNO,t.tasktype,t.TASKPERSONITEMS,t.ENDTIME,t.comcode,t.inbox,t.trackid
FROM (
SELECT  REGISTNO
,case when tasktype = 'PersonTrace' and vfield32 = '13' then 'PersonMeediate'
      when tasktype = 'PersonTrace' and vfield32 = '15' then 'PersonLossApproval'
      else tasktype end as tasktype
,TASKPERSONITEMS,ENDTIME,comcode,inbox,trackid
,row_number() over(partition by REGISTNO,TASKPERSONITEMS,tasktype order by ENDTIME desc) rn 
FROM  ch_zjc.clmbusi_t_edf_task 
WHERE tasktype  in(
'PersonInvestigate'                  --人伤首调
,'PersonArticleInvestigate'          --人伤调查
,'PersonArticleInvestigateAuditOne'  --人伤调查审核
-- ,'PersonMeediate'                    --人伤调解
,'BranchPersonMeediateAuditOne'      --人伤调解一级审核
,'HeadPersonMeediateAuditOne'        --人伤调解三级审核
,'PersonTrace'                       --人伤跟踪
,'PersonTraceAuditOne'               --人伤跟踪审核
-- ,'PersonLossApproval'                --人伤定损
,'PersonAppendLossApproval'          --人伤追加定损
,'HeadPersonLossVerifyOne'           --人伤三级核损
,'BranchPersonLossVerifyOne'         --人伤一级核损
)
and businessstatus not in ('6','7')
and to_date(ENDTIME) = date_sub('${currenttime}',1)
) t
where t.rn = 1

union 

SELECT t.REGISTNO,t.tasktype,t.TASKPERSONITEMS,t.ENDTIME,t.comcode,t.inbox,t.trackid
FROM (
SELECT  REGISTNO
,case when tasktype = 'PersonTrace' and vfield32 = '13' then 'PersonMeediate'
      when tasktype = 'PersonTrace' and vfield32 = '15' then 'PersonLossApproval'
      else tasktype end as tasktype
,TASKPERSONITEMS,ENDTIME,comcode,inbox,trackid
,row_number() over(partition by REGISTNO,TASKPERSONITEMS,tasktype order by ENDTIME desc) rn 
FROM  ch_zjc.clmbusi_t_edf_taskhis 
WHERE tasktype  in(
'PersonInvestigate'                  --人伤首调
,'PersonArticleInvestigate'          --人伤调查
,'PersonArticleInvestigateAuditOne'  --人伤调查审核
-- ,'PersonMeediate'                    --人伤调解 old
,'BranchPersonMeediateAuditOne'      --人伤调解一级审核
,'HeadPersonMeediateAuditOne'        --人伤调解三级审核
,'PersonTrace'                       --人伤跟踪
,'PersonTraceAuditOne'               --人伤跟踪审核
-- ,'PersonLossApproval'                --人伤定损 --old
,'PersonAppendLossApproval'          --人伤追加定损
,'HeadPersonLossVerifyOne'           --人伤三级核损
,'BranchPersonLossVerifyOne'         --人伤一级核损
)
and businessstatus not in ('6','7')
and to_date(ENDTIME) = date_sub('${currenttime}',1)
) t
where t.rn = 1
"

query_2="
drop table if exists ${owner_1}.tmp_renshangfangshenlou_base_info;
create table if not exists ${owner_1}.tmp_renshangfangshenlou_base_info as
SELECT          r.registno,                                     --报案号
                p.comcode,
                r.TASKPERSONITEMS as itemid,                    --伤者标的
                r.tasktype,                                     --节点类型
            --     b.rulename          as rulename,             
                nvl(j.REFERENCEAMOUT_SUM,0)   as REFERENCEAMOUT_SUM,                            --参考金额合计
                nvl(k.ADIUSTCAPAMOUNT_MAX,0)  as ADIUSTCAPAMOUNT_MAX,                          --调解金额合计（含提前）   --伤者最大调解金额
                nvl(i.SUMLOSSAPPROVAL_MAX,0)  as SUMLOSSAPPROVAL_MAX,                          --定损金额合计（含提前）   --伤者最大定损金额
                if(nvl(i.SUMLOSSAPPROVAL_MAX,0) > nvl(k.ADIUSTCAPAMOUNT_MAX,0),nvl(i.SUMLOSSAPPROVAL_MAX,0),nvl(k.ADIUSTCAPAMOUNT_MAX,0)) as Max_item_amount,
                c.personname,                                   --伤者名称
                r.inbox,                                         --定损员代码
                e.username,                                      --定损员名称
                e.mobile,                                        --手机号
                l.sumverifyloss,                                 --总核损金额
                l.sumlossapproval,                               --总定损金额
                l.verifyenddate,                                 --核损通过时间
                r.endtime as operatetimeforhis
FROM  (select registno,TASKPERSONITEMS,inbox,tasktype,endtime,
              row_number() over (partition by  REGISTNO,TASKPERSONITEMS order by ENDTIME desc) rn
              from ${owner_1}.tmp_FSL_node_info) r
inner join ch_zjc.clmbusi_prplregist p
   on r.registno = p.registno
inner join ch_zjc.clmbusi_prplperson c
   on r.TASKPERSONITEMS = c.itemid 
inner join (select itemid
                  ,nvl(max(sumverifyloss),0) as sumverifyloss
                  ,nvl(max(sumlossapproval),0) as sumlossapproval
                  ,max(verifyenddate)    as verifyenddate
                  from ch_zjc.clmbusi_prplpersonlossapproval 
                  where nvl(earlyendcaseflag,'0') = '0' --剔除只做提前结案的案件
               --    and verifyenddate = '2022-03-31'
            group by itemid)  l    --区伤者的定核损金额
on l.itemid = r.TASKPERSONITEMS
left join (select * from ch_zjc.clmbusi_prpduser where dml_type <> 'D') e --员工代码表，取操作员名字
  on r.inbox = e.usercode
left join (select itemid
                    , nvl(sum(referenceamout),0) as REFERENCEAMOUT_SUM --伤者参考金额之和
               from ch_zjc.clmbusi_prplpersonlossfee --费用表
               group by itemid
) j
on j.itemid = r.TASKPERSONITEMS
left join
       (select itemid
               ,nvl(max(SUMLOSSAPPROVAL),0) as SUMLOSSAPPROVAL_MAX --伤者最大定损金额
        from   ch_zjc.clmbusi_PRPLPERSONLOSSAPPROVALTRACK  --定核损轨迹表
        group by
               itemid
       ) i
  on i.itemid = r.TASKPERSONITEMS
left join
       (select b.itemid
            ,nvl(max(b.ADIUSTCAPAMOUNT_sum),0) as ADIUSTCAPAMOUNT_MAX --伤者最大调解金额
            from
                 (select a.itemid
                         ,a.trackid
                         ,nvl(sum(a.ADIUSTCAPAMOUNT),0) as ADIUSTCAPAMOUNT_sum --伤者调解金额
                        from   ch_zjc.CLMBUSI_PRPLPERSONTRACKLOSSFEETRACK a --定核损轨迹表
                        group by a.itemid ,a.trackid
                        )b
                group by b.itemid
                ) k
on  k.itemid = r.TASKPERSONITEMS
where r.rn = 1
"

query_3="
drop table if exists ${owner_1}.tmp_FSL_touch_amount_info;  
create table if not exists ${owner_1}.tmp_FSL_touch_amount_info as 
select a.registno,
       a.ITEMID,
       a.feetypecode,
       a.feetypename,
       b.rulename,
       nvl(e.referenceamout, 0)              as referenceamout,         --参考最大参考金额
       nvl(k.ADIUSTCAPAMOUNT_MAX, 0)         as adiustcapamount,        --费用项最大调解金额
       nvl(m.LOSSAPPROVALAMOUNT_MAX, 0)      as reallossapprovalamount, --费用项最大定损金额
       nvl(max(a.esticlaimamount), 0)        as esticlaimamount,        --预计赔偿金额,
       nvl(e.verifyamount, 0)                as verifyamount,           --核损通过金额
       if(nvl(k.ADIUSTCAPAMOUNT_MAX, 0) > nvl(m.LOSSAPPROVALAMOUNT_MAX, 0), nvl(k.ADIUSTCAPAMOUNT_MAX, 0),
          nvl(m.LOSSAPPROVALAMOUNT_MAX, 0))  as MAX_fee_amount
from 
          (select a.registno
                         , a.ITEMID
                         , a.feetypecode
                         , a.feetypename
                         , a.esticlaimamount
                         , a.operatetimeforhis
                         ,row_number() over (partition by a.registno,a.ITEMID,a.feetypecode order by operatetimeforhis desc) rn
                    from ch_zjc.clmbusi_prplriskpersondfeetrack a
                    where to_date(a.operatetimeforhis) =date_sub('${currenttime}',1)
) a
inner join (select itemid,feeitem,concat_ws('/', collect_set(rulename)) as rulename from  CH_ZJC.CLMBUSI_PRPLPERSONRISKREPORT 
            where (rulename LIKE '%渗漏%' OR rulename LIKE '%FS%')
            and risklevel in ('H', 'L1', 'L2', 'L3')
            and cast(sumexceedvalue as double)>0.00
            group by itemid,feeitem
) b
          on a.itemid = b.itemid
          and a.feetypename = b.feeitem
left join (select itemid
           , feetypecode                                           --费用名称
           , feetypename
           , nvl(sum(reallossapprovalamount), 0) as verifyamount   --费用项核损金额
           , nvl(max(referenceamout), 0)         as referenceamout --费用项最大参考金额
      from ch_zjc.clmbusi_prplpersonlossfee --费用表
      group by itemid, feetypecode, feetypename
) e
            on e.itemid = a.itemid
            and e.feetypename = a.feetypename
         left join (select a.itemid 
                          ,a.feetypecode
                          ,nvl(MAX(a.ADIUSTCAPAMOUNT), 0) as ADIUSTCAPAMOUNT_MAX --            费用项最大调解金额
                    from CH_ZJC.CLMBUSI_PRPLPERSONTRACKLOSSFEETRACK a --定核损轨迹表
                    group by a.itemid, a.feetypecode
) k
             on k.itemid = a.itemid
             and k.feetypecode = a.feetypecode
         left join ( select a.itemid
                           ,a.feetypecode
                           ,nvl(MAX(a.reallossapprovalamount), 0) as LOSSAPPROVALAMOUNT_MAX --费用项目最大定损金额
                    from CH_ZJC.CLMBUSI_PRPLPERSONLOSSAPPROVALFEETRACK a --定核损轨迹表
                   group by a.itemid, a.feetypecode
) m
     on m.itemid = a.itemid
     and m.feetypecode = a.feetypecode
where a.rn = 1
group by a.registno, a.ITEMID, a.feetypecode, a.feetypename, e.referenceamout, e.verifyamount, b.rulename,
         k.ADIUSTCAPAMOUNT_MAX, m.LOSSAPPROVALAMOUNT_MAX
"


query_4="
drop table if exists ${owner_1}.TEMP_ClAIM_PERSON_FSL_BASE_INFO_FZ;
create table if not exists ${owner_1}.TEMP_ClAIM_PERSON_FSL_BASE_INFO_FZ as
select 
 t.registno
,t.comcode
,t.itemid
,t.REFERENCEAMOUT_SUM              --伤者参考金额
,t.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
,t.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额
,t.MAX_fee_amount          as chufa_amt
,t.sumnewadiustcapamount            --费用项最大调解金额合计
,t.sumnewreallossapprovalamount     --费用项最大定损金额合计
,t.sumnewesticlaimamount            --费用项目预计赔偿金额合计
,t.verifyamount                     --费用项核损通过金额合计
,t.tasktype
,t.sumverifyloss
,t.verifyenddate
,t.rulename
,t.inbox
,t.username
,t.mobile
,t.operatetimeforhis
from (
    select 
     b.registno
    ,b.comcode
    ,b.itemid
    ,b.tasktype
    ,b.REFERENCEAMOUT_SUM              --伤者参考金额
    ,b.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
    ,b.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额
    ,nvl(sum(a.referenceamout),0)          as sumreferenceamout                --费用项最大参考金额合计
    ,nvl(sum(a.adiustcapamount),0)         as sumnewadiustcapamount            --费用项最大调解金额合计
    ,nvl(sum(a.reallossapprovalamount),0)  as sumnewreallossapprovalamount     --费用项最大定损金额合计
    ,nvl(sum(a.esticlaimamount),0)         as sumnewesticlaimamount            --费用项预计赔偿金额合计
    ,nvl(sum(a.verifyamount),0)            as verifyamount                      --费用核损通过金额合计
    ,nvl(SUM(a.MAX_fee_amount),0)          as MAX_fee_amount
    ,concat_ws('/', collect_set(a.rulename)) as rulename
    ,b.sumverifyloss
    ,b.verifyenddate
    ,b.inbox
    ,b.username
    ,b.mobile
    ,b.operatetimeforhis
    from ${owner_1}.tmp_renshangfangshenlou_base_info b
    left join ${owner_1}.tmp_FSL_touch_amount_info a
    on a.itemid = b.itemid
    where b.MAX_item_amount > b.REFERENCEAMOUT_SUM --伤者触发防渗漏
    and rulename is not null  --规则触发防渗漏
    group by 
           b.registno
          ,b.comcode
          ,b.itemid
          ,b.tasktype
          ,b.REFERENCEAMOUT_SUM              --伤者参考金额
          ,b.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
          ,b.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额
          ,b.sumverifyloss
          ,b.verifyenddate
          ,b.inbox
          ,b.username
          ,b.mobile
          ,b.operatetimeforhis
) t
"

query_5="
drop table if exists ${owner_1}.TEMP_ClAIM_PERSON_FSL_BASE_INFO_FM;
create table if not exists ${owner_1}.TEMP_ClAIM_PERSON_FSL_BASE_INFO_FM as
select 
 t.registno
,t.comcode
,t.itemid
,t.REFERENCEAMOUT_SUM              --伤者参考金额
,t.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
,t.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额 
,case when t.tasktype in ('PersonLossApproval','PersonAppendLossApproval','BranchPersonLossVerifyOne','HeadPersonLossVerifyOne') then t.SUMLOSSAPPROVAL_MAX 
           --人伤定损或人伤核损阶段，取伤者最大定损金额
      when t.tasktype in ('PersonMeediate','BranchPersonMeediateAuditOne','HeadPersonMeediateAuditOne' ) then t.ADIUSTCAPAMOUNT_MAX 
           --人伤调解阶段取伤者最大调解金额
      when t.tasktype in ('PersonTrace','PersonTraceAuditOne','PersonInvestigate','PersonArticleInvestigate','PersonArticleInvestigateAuditOne')  then sumnewesticlaimamount  
           --人伤跟踪（除人伤定损和人伤调解）阶段，取伤者预计赔偿金额
      else 0 end as chufa_amt --触发金额
,t.tasktype
,t.sumreferenceamout
,t.sumnewadiustcapamount
,t.sumnewreallossapprovalamount
,t.sumnewesticlaimamount
,t.verifyamount                     --费用项核损通过金额
,t.sumverifyloss
,t.verifyenddate
,t.rulename 
,t.inbox
,t.username
,t.operatetimeforhis
from (
    select 
     b.registno
    ,b.comcode
    ,b.itemid
    ,b.REFERENCEAMOUT_SUM              --伤者参考金额
    ,b.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
    ,b.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额 
    ,b.tasktype,
    nvl(sum(a.referenceamout),0)         as sumreferenceamout,                --费用项最大参考金额合计
    nvl(sum(a.adiustcapamount),0)        as sumnewadiustcapamount,            --费用项最大调解金额合计
    nvl(sum(a.reallossapprovalamount),0) as sumnewreallossapprovalamount,     --费用项最大定损金额合计
    nvl(sum(a.esticlaimamount),0)        as sumnewesticlaimamount,            --费用项预计赔偿金额合计
    nvl(sum(a.verifyamount),0)           as verifyamount                      --费用核损通过金额合计
    ,concat_ws('/', collect_set(a.rulename)) as rulename
    ,b.sumverifyloss
    ,b.verifyenddate
    ,b.inbox
    ,b.username
    ,b.operatetimeforhis
    from ${owner_1}.tmp_renshangfangshenlou_base_info b
    left join ${owner_1}.tmp_FSL_touch_amount_info a
    on a.itemid = b.itemid
    group by 
           b.registno
          ,b.comcode
          ,b.itemid
          ,b.tasktype
          ,b.REFERENCEAMOUT_SUM              --伤者参考金额
          ,b.ADIUSTCAPAMOUNT_MAX             --伤者最大调解金额
          ,b.SUMLOSSAPPROVAL_MAX             --伤者最大定损金额
          ,b.sumverifyloss
          ,b.verifyenddate
          ,b.inbox
          ,b.username
          ,b.operatetimeforhis
) t
"


#####################################程序运行###################################
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数Shlog "INFO" "query_1-任务流表中-降赔审核通过数据"   ${logfile}
Shlog "INFO" "query_1-防渗漏基础数据"   ${logfile}
Insert_Partition "${query_1}" "${logfile}" "${tmp_table_1}"  "${source_para}"

Shlog "INFO" "query_2-防渗漏伤者基础数据"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${tmp_table_2}"  "${source_para}"

Shlog "INFO" "query_2-防渗漏费用项基础数据"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${tmp_table_3}"  "${source_para}"

Shlog "INFO" "query_3-防渗漏触发分子数据"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${tmp_table_4}"  "${source_para}"

Shlog "INFO" "query_4-防渗漏触发分母数据"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${tmp_table_5}"  "${source_para}"

Shlog "INFO" "ClAIM_PERSON_FSL_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "人伤防渗漏基础数据"   ${logfile}



endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


