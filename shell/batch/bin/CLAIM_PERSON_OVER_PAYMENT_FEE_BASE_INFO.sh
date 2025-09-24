#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh
#脚本功能:      人伤超标费用项金额基本信息
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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

delete_part_zone=`date -d "$v_end_date -7 day" +%Y%m%d`

owner_1=${CH_ZZT_ZHLP}


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.TMP_CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO_1"
table_tmp_2="${owner_1}.TMP_CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO_2"
table="${owner_1}.CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO"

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
select registno --报案号
      ,itemid --itemId
      ,costitemcode --费用项code
      ,costitemname --费用项name
      ,sum(sumtotal) as sumtotal --费用参考金额
  from (select registno --报案号
              ,itemid --itemId
              ,costitemcode --费用项code
              ,costitemname --费用项name
              ,(unitamountshandardval * daycountshandardval) as sumtotal --费用参考金额
          from ch_zjc.clmbusi_prploverpaymentinfo --超额赔付主表
         where costitemcode in ('14', '15', '34', '56', '53') -- 费用项code：14护理费,15误工费,34伙食补助费,56 交通费用,53营养费
           and dml_type <> 'D'
        union
        select registno --报案号
              ,itemid --itemId
              ,costitemcode --费用项code
              ,costitemname --费用项name
              ,(unitamountshandardval * yearcountstandardval) as sumtotal --费用参考金额
          from ch_zjc.clmbusi_prploverpaymentinfo --超额赔付主表
         where costitemcode in ('19') -- 费用项code：19死亡赔偿金
           and dml_type <> 'D'
        union
        select registno --报案号
              ,itemid --itemId
              ,costitemcode --费用项code
              ,costitemname --费用项name
              ,(unitamountshandardval * yearcountstandardval * disabilityratestandardval) as sumtotal --费用参考金额
          from ch_zjc.clmbusi_prploverpaymentinfo --超额赔付主表
         where costitemcode in ('17') -- 费用项code：17残疾赔偿金
           and dml_type <> 'D'
        union
        select registno --报案号
              ,itemid --itemId
              ,costitemcode --费用项code
              ,costitemname --费用项name
              ,(unitamountshandardval * yearsupportratetotalstandard * supportloseworkstandard) as sumtotal --费用参考金额
          from ch_zjc.clmbusi_prploverpaymentinfo --超额赔付主表
         where costitemcode in ('21') -- 费用项code：21被扶养人生活费
           and dml_type <> 'D'
        union
        select registno --报案号
              ,itemid --itemId
              ,costitemcode --费用项code
              ,costitemname --费用项name
              ,totalamountshandardval as sumtotal --总金额标准值(费用参考金额)
          from ch_zjc.clmbusi_prploverpaymentinfo --超额赔付主表
         where costitemcode in ('10', '12', '20', '57', '0') -- 费用项code：10医药费，12后续治疗费，20丧葬费，57精神损害抚慰金，0其他
           and dml_type <> 'D') aa
 group by registno, itemid, costitemcode, costitemname
"
#各费用项对应定损金额
query_2="
select itemid --损失标的id
      ,feetypecode --费用代码
      ,sum(reallossapprovalamount) as reallossapprovalamount --定损金额
  from ch_zjc.clmbusi_prplpersonlossfee --理赔涉案人员标的损失明细信息
 where dml_type <> 'D'
 group by itemid, feetypecode
"

#费用参考金额，带出各费用项定损金额
query_3="
select a.registno --报案号
       ,a.itemid --itemId
       ,a.costitemcode --费用项code
       ,a.costitemname --费用项name
       ,nvl(a.sumtotal,0) --费用参考金额
       ,nvl(b.reallossapprovalamount,0) --定损金额
       ,'I'                                                                         as etl_stat_cd                 --数据状态代码
       ,''                                                                          as etl_sys_cd                  --数据来源系统代码
       ,'CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh'                                as etl_job                     --Etl脚本名
       ,'clmbusi_prploverpaymentinfo'                                               as etl_src                     --源表名
       ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
       ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间

  from ${owner_1}.tmp_CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO_1 a
 left join ${owner_1}.tmp_CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO_2 b
    on a.itemid = b.itemid
   and a.costitemcode = b.feetypecode
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-各费用参考金额"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-各费用项对应定损金额"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-费用参考金额，带出各费用项定损金额"   ${logfile}
Insert_Overwrite "${query_3}" "${table}" "${logfile}"  "${source_para}"

Shlog "INFO" "CLAIM_PERSON_OVER_PAYMENT_FEE_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "人伤超标费用项金额基本信息"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

