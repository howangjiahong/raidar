#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PRPL_CAR_REPAIR.sh
#脚本功能:      宽表-可修复配件更换率
#编写人  :      程洋
#编写日期:      2020-12-14
#修改记录:
# sh CLAIM_PRPL_CAR_REPAIR.sh -s 2020-12-13 -e 2020-12-14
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

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_prpl_car_repair_1"
table_tmp_2="${owner_1}.tmp_claim_prpl_car_repair_2"
table="${owner_1}.claim_prpl_car_repair"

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
select a.itemid, --损失标的ID
       a.selfconfigflag, --自定义配件标记 1 系统点选 2 标准点选 0 自定义
       a.thirdfactoryflag, --是否外修厂标志 1 外修 0 非外修
       a.originalcode, --零配件原厂编码
       b.partstandard --配件标准名称
  from ch_zjc.clmbusi_prplcarcomponent a --理赔涉案车辆标的换件项目清单表
 inner join ${owner_2}.dt_kexiufupeijian_partstandard_kinds b
    on a.partstandard = b.partstandard_kinds
 where a.dml_type <> 'D'
"

query_2="
select a.lossapprovalid, --定损单ID
       a.selfconfigflag, --自定义配件标记 1 自定义 0 点选
       a.repairtype, --修理类型代码 01-喷漆，02-钣金，03-拆装，04-辅料，05-其他
       a.compcode, --修理项目代码
       b.compname --修理项目名称
  from ch_zjc.clmbusi_prplcarrepairfee a --理赔涉案车辆标的修理费用清单表
 inner join ${owner_2}.dt_kexiufupeijian_compname_kinds b
    on a.compname = b.compname_kinds
 where a.dml_type <> 'D'
"

query_3="

select t1.lossapprovalcode, --定损人员代码
       t4.username, --定损人员姓名
       t4.comcode, --定损人员归属机构
       t1.lossapprovalid, --定损单ID
       t1.verifyenddate,
       case
         when t2.selfconfigflag in ('1', '2') then
          originalcode
         else
          null
       end as kxf_component, --可修复配件项目(剔除外修项目后即为可修复配件项目)
       case
         when t2.selfconfigflag in ('1', '2') then
          t2.originalcode
       end as originalcode, --配件项目(只取点选的)
       case
         when t3.selfconfigflag = '1' and t3.repairtype = '02' then
          t3.compcode
       end as gs_carrepair, --工时项(只取点选的,只取钣金项目)
       'I',
       '',
       'CLAIM_PRPL_CAR_REPAIR.sh',
       'PRPLCARLOSSAPPROVAL',
       date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss'),	   
       date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')
  from ch_zjc.clmbusi_prplcarlossapproval t1 --理赔涉案车辆标的定核损任务主表
 inner join ch_zjc.clmbusi_prpduser t4
    on t1.lossapprovalcode = t4.usercode
  left join ${owner_1}.tmp_claim_prpl_car_repair_1 t2
    on t1.itemid = t2.itemid
  left join ${owner_1}.tmp_claim_prpl_car_repair_2 t3
    on t1.lossapprovalid = t3.lossapprovalid
 where t1.verifyflag in ('1', '3') --核损通过口径
   and t1.peacecaseflag = 'N' --点选壹账通(为N表示一账通，其他值都是精友)
   and t1.dml_type <> 'D'
   and t4.dml_type <> 'D'
 group by t1.lossapprovalcode,
          t4.username,
          t4.comcode,
          t1.lossapprovalid,
          t1.verifyenddate,
          t2.itemid,
          t2.partstandard,
          t2.selfconfigflag,
          t2.originalcode,
          t3.lossapprovalid,
          t3.compname,
          t3.selfconfigflag,
          t3.repairtype,
          t3.compcode
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-插入字段-损失标的ID 自定义配件标记 1 系统点选 2 标准点选 0 是否外修厂标志 1 外修 0 非外修 零配件原厂编码 配件标准名称"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-定损单ID 自定义配件标记 1 自定义 0 点选  修理类型代码 01-喷漆，02-钣金，03-拆装，04-辅料，05-其他 修理项目代码 修理项目名称"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3"   ${logfile}
Insert_Overwrite "${query_3}" "${table}" "${logfile}" "${source_para}"

Shlog "INFO" "CLAIM_PRPL_CAR_REPAIR.sh"   ${logfile}
Shlog "INFO" "宽表-可修复配件更换率"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

