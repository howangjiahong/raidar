#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh
#脚本功能:      人伤凯泰铭检测结果基本信息
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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

owner_1=${CH_ZZT_ZHLP}


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_1}.CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO"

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

#各费用参考金额
query_1="
select aa.trackid --主键
      ,aa.persontaskid --人伤核损任务taskid
      ,aa.customerclaimid --客户案件流水id
      ,aa.claimnumber --案件号
      ,aa.injuredcode --伤者code（对应itemid）
      ,aa.injuredname --伤者名称
      ,aa.channelnumber --通道号（定损单号）
      ,aa.step --处理环节（2：核损）
      ,aa.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
      ,aa.inputtime --输入日期
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
      ,'I'                                                                         as etl_stat_cd                 --数据状态代码
      ,''                                                                          as etl_sys_cd                  --数据来源系统代码
      ,'CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh'                                as etl_job                     --Etl脚本名
      ,'clmbusi_prplktmpersonresulttrack'                                          as etl_src                     --源表名
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间
  from (select a.trackid --主键
              ,a.persontaskid --人伤核损任务taskid
              ,a.customerclaimid --客户案件流水id
              ,a.claimnumber --案件号
              ,a.injuredcode --伤者code（对应itemid）
              ,a.injuredname --伤者名称
              ,a.channelnumber --通道号（定损单号）
              ,a.step --处理环节（2：核损）
              ,a.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
              ,a.inputtime --输入日期
              ,a.inserttimeforhis --插入时间
              ,a.operatetimeforhis --更新时间
              ,row_number() over(partition by a.injuredcode order by a.operatetimeforhis desc) rn --排序字段
          from ch_zjc.clmbusi_prplktmpersonresulttrack a --人伤凯泰铭检测结果轨迹信息
         where a.checkresult = 'true'
           and a.injuredcode is not null
           and a.injuredcode <> ''
           and a.dml_type <> 'D') aa
 where aa.rn = 1
 union all 
select aa.trackid --主键
      ,aa.persontaskid --人伤核损任务taskid
      ,aa.customerclaimid --客户案件流水id
      ,aa.claimnumber --案件号
      ,aa.injuredcode --伤者code（对应itemid）
      ,aa.injuredname --伤者名称
      ,aa.channelnumber --通道号（定损单号）
      ,aa.step --处理环节（2：核损）
      ,aa.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
      ,aa.inputtime --输入日期
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
      ,'I'                                                                         as etl_stat_cd                 --数据状态代码
      ,''                                                                          as etl_sys_cd                  --数据来源系统代码
      ,'CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh'                                as etl_job                     --Etl脚本名
      ,'clmbusi_prplktmpersonresulttrack'                                          as etl_src                     --源表名
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
      ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间
  from (select a.trackid --主键
              ,a.persontaskid --人伤核损任务taskid
              ,a.customerclaimid --客户案件流水id
              ,a.claimnumber --案件号
              ,a.injuredcode --伤者code（对应itemid）
              ,a.injuredname --伤者名称
              ,a.channelnumber --通道号（定损单号）
              ,a.step --处理环节（2：核损）
              ,a.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
              ,a.inputtime --输入日期
              ,a.inserttimeforhis --插入时间
              ,a.operatetimeforhis --更新时间
              ,row_number() over(partition by a.injuredcode order by a.operatetimeforhis desc) rn --排序字段
          from ch_zjc.clmbusi_prplktmpersonresulttrack a --人伤凯泰铭检测结果轨迹信息
         where a.checkresult = 'false'
           and a.injuredcode is not null
           and a.injuredcode <> ''
           and a.dml_type <> 'D') aa
 where aa.rn = 1
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数Shlog "INFO" "query_1-人伤凯泰铭检测结果基本信息"   ${logfile}
Insert_Overwrite "${query_1}" "${table}" "${logfile}" "${source_para}"  

Shlog "INFO" "CLAIM_PERSON_KTM_CHECK_RESULT_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "人伤凯泰铭检测结果基本信息"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

