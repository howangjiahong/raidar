#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PROP_LOSS_APPROVAL.sh
#脚本功能:      宽表-定损单信息(财)-宽表生成逻辑
#编写人  :      panwei
#编写日期:      2021-04-23
#修改记录:
# sh CLAIM_PROP_LOSS_APPROVAL.sh -s 2020-09-17 -e 2020-09-17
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
ACTION="inc"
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
        elif [ "$1" = "-ac" ]
        then
                shift 1
                ACTION="$1"
        else
                Usage
    fi
        shift 1
done

UNION=""
if [ "${ACTION}" = "all" ]
then UNION="--"
fi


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
twodaysago=`date -d "$v_end_date -2 day" +%Y%m%d`
part_zone=${v_end_date//-/}
part_zone_yesterday=${v_beg_date//-/}
currenttime=${v_end_date}

owner_1=${CH_ZZT_ZHLP}

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_inc="${owner_1}.CLAIM_PROP_LOSS_APPROVAL_INC"
table_all="${owner_1}.CLAIM_PROP_LOSS_APPROVAL_ALL"
table="${owner_1}.CLAIM_PROP_LOSS_APPROVAL"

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

# 临时表创建
query_1="
   select t1.lossapprovalid                                        as lossapprovalid
          ,t2.certa_usercode                                     as certa_usercode
          ,t2.certa_username                                       as certa_username
          ,t2.certa_comcode                                        as certa_comcode
          ,t3.verifyflag                                           as verifyflag
          ,t2.verifyenddate                                        as verifyenddate
          ,t2.sumverifyloss                                        as sumverifyloss
          ,t4.registno                                             as registno
          ,t4.policy_comcode                                       as policy_comcode
          ,'I'                                                     as etl_stat_cd
          ,''                                                      as etl_sys_cd
          ,'CLAIM_PROP_LOSS_APPROVAL.sh'                           as etl_job
          ,'prplproplossapproval,prplregist,prpllossapprovaldet'   as etl_src
          ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')    as etl_inst_dttm
          ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')    as etl_upd_dttm

     from (
          select lossapprovalid
          from(
               select lossapprovalid 
                 from ch_zjc.clmbusi_prplproplossapproval 
                where to_date(operatetimeforhis)  >= date_sub('${currenttime}',7) or 'all' = '${ACTION}' and dml_type <> 'D'
               union all
               select lossapprovalid 
                 from ch_zjc.clmbusi_prpllossapprovaldet 
                where to_date(operatetimeforhis)  >= date_sub('${currenttime}',7) or 'all' = '${ACTION}' and dml_type <> 'D'
                union all
		       select
               a.lossapprovalid 
               from ch_zjc.clmbusi_prplproplossapproval a
               inner join ch_zjc.clmbusi_prpduser b
                 on a.lossapprovalcode = b.usercode
                 where to_date(b.operatetimeforhis) >= date_sub('${currenttime}',7) or 'all' = '${ACTION}' and b.dml_type <> 'D'
              )
              group by lossapprovalid
          ) t1

left join (
           select prplproplossapproval.lossapprovalid                       as lossapprovalid  --定损单id
                 ,prplproplossapproval.lossapprovalcode                     as certa_usercode  --定损员工号
                 ,prpduser.username                                         as certa_username  --定损员姓名
                 ,prpduser.comcode                                          as certa_comcode   --定损员所属机构
                 ,prplproplossapproval.verifyenddate                        as verifyenddate   --核损通过时间
                 ,prplproplossapproval.sumverifyloss                        as sumverifyloss   --核损最终的金额
             from ch_zjc.clmbusi_prplproplossapproval prplproplossapproval                     --财产定核损任务主表
            inner join ch_zjc.clmbusi_prpduser prpduser                                        --员工代码表
               on prplproplossapproval.lossapprovalcode = prpduser.usercode
            where prplproplossapproval.dml_type <> 'D'
              and prpduser.dml_type <> 'D'
           ) t2
       on t1.lossapprovalid = t2.lossapprovalid

left join (
           select prplproplossapproval.lossapprovalid as lossapprovalid --定损单id
                 ,prplproplossapproval.verifyflag as verifyflag --核损状态
             from ch_zjc.clmbusi_prplproplossapproval prplproplossapproval --财产定核损任务主表
            inner join (
              select registno, lossapprovalid
              from ch_zjc.clmbusi_prpllossapprovaldet --定核损费用明细信息
              where dml_type<>'D'
              group by registno, lossapprovalid
           )prpllossapprovaldet
              on prplproplossapproval.lossapprovalid = prpllossapprovaldet.lossapprovalid
            where prplproplossapproval.dml_type <> 'D'
          ) t3
       on t1.lossapprovalid = t3.lossapprovalid

left join (
           select prplproplossapproval.lossapprovalid                        as lossapprovalid  --定损单ID
                 ,max(prplregist.registno)                                       as registno        --承保机构
                 ,max(prplregist.comcode)                                        as policy_comcode  --承保机构
             from ch_zjc.clmbusi_prplproplossapproval prplproplossapproval                       --车辆定核损任务主表
            inner join ch_zjc.clmbusi_prpllossapprovaldet prpllossapprovaldet                  --定核损费用明细信息
               on prplproplossapproval.lossapprovalid = prpllossapprovaldet.lossapprovalid
            inner join ch_zjc.clmbusi_prplregist prplregist                                    --案件基本信息表
               on prpllossapprovaldet.registno = prplregist.registno
            where prplproplossapproval.dml_type <> 'D'
              and prpllossapprovaldet.dml_type <> 'D'
              and prplregist.dml_type <> 'D'
              group by prplproplossapproval.lossapprovalid
           ) t4
        on t1.lossapprovalid = t4.lossapprovalid
"

query_2="
 select lossapprovalid
         ,certa_usercode
         ,certa_username
         ,certa_comcode
         ,verifyflag
         ,verifyenddate
         ,sumverifyloss
         ,registno
         ,policy_comcode
         ,etl_stat_cd
         ,etl_sys_cd
         ,etl_job
         ,etl_src
         ,etl_inst_dttm
         ,etl_upd_dttm
  from ${table_all}
 where part_zone = '${part_zone_yesterday}'  
"

query_3="
 select lossapprovalid
         ,certa_usercode
         ,certa_username
         ,certa_comcode
         ,verifyflag
         ,verifyenddate
         ,sumverifyloss
         ,registno
         ,policy_comcode
         ,etl_stat_cd
         ,etl_sys_cd
         ,etl_job
         ,etl_src
         ,etl_inst_dttm
         ,etl_upd_dttm
  from ${table_inc}
"

query_4="
alter table ${owner_1}.CLAIM_PROP_LOSS_APPROVAL_ALL drop if exists partition(part_zone='$twodaysago'); 
alter table ${owner_1}.CLAIM_PROP_LOSS_APPROVAL_ALL add if not exists partition(part_zone='$part_zone');
insert overwrite table ${owner_1}.CLAIM_PROP_LOSS_APPROVAL_ALL partition(part_zone='$part_zone')
select lossapprovalid
         ,certa_usercode
         ,certa_username
         ,certa_comcode
         ,verifyflag
         ,verifyenddate
         ,sumverifyloss
         ,registno
         ,policy_comcode
         ,etl_stat_cd
         ,etl_sys_cd
         ,etl_job
         ,etl_src
         ,etl_inst_dttm
         ,etl_upd_dttm
  from ${table}
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-宽表-定损单信息(财) 数据融合到增量表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_inc}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-加载前天全量数据到全量临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${table}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-宽表-定损单信息(财) 数据融合到MERGE表"   ${logfile}
Merge_BySql "${table}" "${query_3} " "lossapprovalid" "${logfile}"  "${source_para}" #"${table_del}"

Shlog "INFO" "query_4-宽宽表-定损单信息(财) 数据融合到全量表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table_all}" "${source_para}"

Shlog "INFO" "CLAIM_PROP_LOSS_APPROVAL.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(财)-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

