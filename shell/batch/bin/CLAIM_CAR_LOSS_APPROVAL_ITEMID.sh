#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_LOSS_APPROVAL_ITEMID.sh
#脚本功能:      宽表-损失标的信息(车)-宽表生成逻辑
#编写人  :      程洋
#编写日期:      2020-11-25
#修改记录:
# sh CLAIM_CAR_LOSS_APPROVAL_ITEMID.sh -s 2020-09-17 -e 2020-09-17 -d 2020-04-01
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

owner_1="ch_zzt_zhlp"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_car_loss_approval_itemid_1"
table="${owner_1}.claim_car_loss_approval_itemid"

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
# 车定损基本信息表 临时表 定损员工号     定损员姓名     定损员所属机构  定损类型       定损结束日期
# 车定损基本信息表 临时表 报案号
# 车定损基本信息表 临时表 车牌
query_1="
select
     a.itemid                                   as itemid                      --'损失标的'
    ,a.lossapprovalid                           as lossapprovalid              --'定损单ID'
    ,a.lossapprovalcode                         as certa_usercode              --'定损人代码'
    ,b.username                                 as certa_username              --'定损人姓名'
    ,b.comcode                                  as certa_comcode               --'定损人所属机构代码'
    ,a.lossapprovaltype                         as lossapprovaltype            --'定损类型 0正常定损1移动定损2后援定损'
    ,a.lossapprovalenddate                      as lossapprovalenddate         --'定损结束日期'
    ,a.verifyflag                               as verifyflag                  --'核损状态'
    ,a.verifyfinaldate                          as verifyenddate               --'核损通过时间'
    ,a.firstlossapproval                        as firstlossmoney              --'初次定损金额'
    ,a.sumverifyloss                            as sumverifyloss               --'核损最终的金额'
    ,a.summanhourfee                            as summanhourfee               --'定损单工时费'
    ,''                                         as etl_stat_cd                 --'数据状态代码'
    ,''                                         as etl_sys_cd                  --'数据来源系统代码'
    ,''                                         as etl_job                     --'Etl脚本名'
    ,''                                         as etl_src                     --'源表名'
    ,''                                         as etl_inst_dttm               --'记录插入时间'
    ,''                                         as etl_upd_dttm                --'数据更新时间'
from ch_zjc.clmbusi_prplcarlossapproval a
inner join ch_zjc.clmbusi_prpduser b
    on a.lossapprovalcode = b.usercode
where a.dml_type != 'D'
    and b.dml_type != 'D'
"

# 插入分区宽表
query_2="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
     cast(concat_ws('',collect_set(itemid                 ))                                as string       )        as itemid                      --'损失标的'
    ,cast(lossapprovalid                                                                    as string       )        as lossapprovalid              --'定损单ID'
    ,cast(concat_ws('',collect_set(certa_usercode         ))                                as string       )        as certa_usercode              --'定损人代码'
    ,cast(concat_ws('',collect_set(certa_username         ))                                as string       )        as certa_username              --'定损人姓名'
    ,cast(concat_ws('',collect_set(certa_comcode         ))                                as string       )        as certa_comcode               --'定损人所属机构代码'
    ,cast(concat_ws('',collect_set(lossapprovaltype       ))                                as string       )        as lossapprovaltype            --'定损类型 0正常定损1移动定损2后援定损'
    ,cast(concat_ws('',collect_set(lossapprovalenddate    ))                                as string       )        as lossapprovalenddate         --'定损结束日期'
    ,cast(concat_ws('',collect_set(verifyflag             ))                                as string       )        as verifyflag                  --'核损状态'
    ,cast(concat_ws('',collect_set(verifyenddate          ))                                as string       )        as verifyenddate               --'核损通过时间'
    ,cast(max(firstlossmoney)                                                               as decimal(22,9))        as firstlossmoney              --'初次定损金额'
    ,cast(max(sumverifyloss)                                                                as decimal(22,9))        as sumverifyloss               --'核损最终的金额'
    ,cast(max(summanhourfee)                                                                as decimal(22,9))        as summanhourfee               --'定损单工时费'
    ,cast('I'                                                                               as string       )        as etl_stat_cd                 --数据状态代码
    ,cast(''                                                                                as string       )        as etl_sys_cd                  --数据来源系统代码
    ,cast('CLAIM_CAR_LOSS_APPROVAL_ITEMID.sh'                                               as string       )        as etl_job                     --Etl脚本名
    ,cast('PRPLCARLOSSAPPROVAL'                                                             as string       )        as etl_src                     --源表名
    ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                            as string       )        as etl_inst_dttm               --记录插入时间
    ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                            as string       )        as etl_upd_dttm                --数据更新时间
from ${owner_1}.tmp_claim_car_loss_approval_itemid_1 
group by lossapprovalid
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-插入字段-定损单id 定损员工号 定损员姓名 定损员所属机构 定损类型 定损结束日期 核损状态 核损通过时间 初次定损金额 核损最终的金额 定损单工时费 报案号 车牌 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-损失标的信息(车)-宽表数据融合"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_CAR_LOSS_APPROVAL_ITEMID.sh"   ${logfile}
Shlog "INFO" "宽表-损失标的信息(车)-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

