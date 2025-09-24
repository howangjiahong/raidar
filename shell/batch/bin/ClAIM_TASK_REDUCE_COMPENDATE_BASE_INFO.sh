#!/bin/bash
###############################################################################
#脚本名称:      ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh
#脚本功能:      任务流表中-降赔审核通过数据
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_1}.ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO"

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
query_0_0="
drop table if exists ${owner_2}.tmp_claim_quota_model_person_injury_user_info;
create table ${owner_2}.tmp_claim_quota_model_person_injury_user_info as 
SELECT t.REGISTNO,t.tasktype,t.businesskey,t.ENDTIME,t.comcode，inbox
FROM (
SELECT  REGISTNO,tasktype,businesskey,ENDTIME,comcode,inbox
ROW_NUMBER() over(partition by businesskey order by ENDTIME desc) rn
FROM  ch_zjc.clmbusi_t_edf_task 
WHERE tasktype  in(
'PersonInvestigate'
,'PersonArticleInvestigate'
,'PersonMeediate'
,'HeadPersonMeediateAuditOne'
,'BranchPersonMeediateAuditOne'
,'PersonTrace'
,'PersonLossApproval'
,'PersonArticleInvestigateAuditOne'
,'HeadPersonLossVerifyOne'
,'BranchPersonLossVerifyOne'
,'PersonAppendLossApproval'
,'PersonTraceAuditOne')
and businessstatus not in ('6','7')
and to_date(ENDTIME) = date_sub('${currenttime}',1)
) t
where t.rn = 1

union 

SELECT t.REGISTNO,t.tasktype,t.businesskey,t.ENDTIME,t.comcode,inbox
FROM (
SELECT  REGISTNO,tasktype,businesskey,ENDTIME,comcode,inbox,
ROW_NUMBER() over(partition by businesskey order by ENDTIME desc) rn
FROM  ch_zjc.clmbusi_t_edf_taskhis 
WHERE tasktype  in(
'PersonInvestigate'
,'PersonArticleInvestigate'
,'PersonMeediate'
,'HeadPersonMeediateAuditOne'
,'BranchPersonMeediateAuditOne'
,'PersonTrace'
,'PersonLossApproval'
,'PersonArticleInvestigateAuditOne'
,'HeadPersonLossVerifyOne'
,'BranchPersonLossVerifyOne'
,'PersonAppendLossApproval'
,'PersonTraceAuditOne')
and businessstatus not in ('6','7')
and to_date(ENDTIME) = date_sub('${currenttime}',1)
where t.rn = 1
"



#各费用参考金额
query_1="
select a.registno --报案号
      ,a.vfield8 --批次号
      ,a.vfield21 --是否同意 Y同意 N不同意
      ,a.createtime --任务开始日期
      ,a.endtime --任务结束日期（降赔审核通过时间）
      ,a.inbox --个人队列（审核人工号）
      ,a.comcode --承保机构
      ,a.tasktype --任务类型 分公司降赔审核：branchreducecompensateaudit、总公司降赔审核：headreducecompensateaudit
      ,b.reducepay --申报减损金额
      ,d.username --审核人姓名
      ,d.usercode --审核人code
      ,d.comcode as  usercomcode--审核人code
      ,d.mobile --手机号码
      ,'I'                                                                         as etl_stat_cd                 --数据状态代码
      ,''                                                                          as etl_sys_cd                  --数据来源系统代码
      ,'ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh'                                 as etl_job                     --Etl脚本名
      ,'clmbusi_t_edf_task'                                                        as etl_src                     --源表名
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间
  from (
        select aa.registno --报案号
              ,aa.vfield8 --批次号
              ,aa.vfield21 --是否同意 Y同意 N不同意
              ,aa.createtime --任务开始日期
              ,aa.endtime --任务结束日期（降赔审核通过时间）
              ,aa.inbox --个人队列（审核人工号）
              ,aa.comcode --承保机构
              ,aa.tasktype --任务类型 分公司降赔审核：branchreducecompensateaudit、总公司降赔审核：headreducecompensateaudit
              from (
        select a.registno --报案号
              ,a.vfield8 --批次号
              ,a.vfield21 --是否同意 Y同意 N不同意
              ,a.createtime --任务开始日期
              ,a.endtime --任务结束日期（降赔审核通过时间）
              ,a.inbox --个人队列（审核人工号）
              ,a.comcode --承保机构
              ,a.tasktype --任务类型 分公司降赔审核：branchreducecompensateaudit、总公司降赔审核：headreducecompensateaudit
              ,row_number() over(partition by a.registno,a.vfield8 order by a.createtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_task a
         where lower(a.tasktype) in ('branchreducecompensateaudit', 'headreducecompensateaudit')
           and a.dml_type <> 'D'
           ) aa
           where aa.rn = 1 and lower(aa.vfield21) = 'y'
        union
        select aa.registno --报案号
              ,aa.vfield8 --批次号
              ,aa.vfield21 --是否同意 Y同意 N不同意
              ,aa.createtime --任务开始日期
              ,aa.endtime --任务结束日期（降赔审核通过时间）
              ,aa.inbox --个人队列（审核人工号）
              ,aa.comcode --承保机构
              ,aa.tasktype --任务类型 分公司降赔审核：branchreducecompensateaudit、总公司降赔审核：headreducecompensateaudit
              from (
        select a.registno --报案号
              ,a.vfield8 --批次号
              ,a.vfield21 --是否同意 Y同意 N不同意
              ,a.createtime --任务开始日期
              ,a.endtime --任务结束日期（降赔审核通过时间）
              ,a.inbox --个人队列（审核人工号）
              ,a.comcode --承保机构
              ,a.tasktype --任务类型 分公司降赔审核：branchreducecompensateaudit、总公司降赔审核：headreducecompensateaudit
              ,row_number() over(partition by a.registno,a.vfield8 order by a.createtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_taskhis a
         where lower(a.tasktype) in ('branchreducecompensateaudit', 'headreducecompensateaudit')
           and a.dml_type <> 'D'
           ) aa
           where aa.rn = 1 and lower(aa.vfield21) = 'y'
        )
  a --降赔审核通过数据
 inner join (
            select registno --报案号
                  ,brachno --批次号
                  ,sum(reducepay) as reducepay --申报减损金额
             from ch_zjc.clmbusi_prplreducecompensate --降赔信息表
            where casetypecode = '003' --人伤减损
			  and typedetailcode in ('00315','00324','00313','00314','00312','00318','00320','00317','00321','00311','00316','00310','00319','00322') --00315 被抚养人生活费打假、00324 参与度打假、00313 残疾辅助器打假、00314 城农标打假、00312 后续治疗费打假、00318 护理费打假、00320 护理依赖费打假、00317 伙食补助费打假、00321 交通费打假、311 伤残等级打假、00316 误工费打假、00310 医疗费打假、00319 营养费打假、00322 住宿费打假
              and dml_type <> 'D'
            group by registno, brachno) b --降赔金额数据
    on a.vfield8 = b.brachno
 inner join ch_zjc.clmbusi_prpduser d --员工代码表
     on a.inbox = d.usercode
 where d.dml_type <> 'D'
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

# Shlog "INFO" "query_0_0-人伤反黄牛清单数据 task任务操作员"   ${logfile}
# Insert_Partition "${query_0_0}" "${logfile}" "${table_tmp_1}"  "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-任务流表中-降赔审核通过数据"   ${logfile}
Insert_Overwrite "${query_1}" "${table}" "${logfile}"  "${source_para}"

Shlog "INFO" "ClAIM_TASK_REDUCE_COMPENDATE_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "任务流表中-降赔审核通过数据"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

