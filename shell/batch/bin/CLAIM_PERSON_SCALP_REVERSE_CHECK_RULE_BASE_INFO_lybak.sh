#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh
#脚本功能:      人伤反黄牛反嫁接检测规则基本信息
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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
tmp_table_1="${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_01"
table="${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO"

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
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.scalperscore --反黄牛风险评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname --规则名称
      ,'1' --数据来源标识 1.反嫁接风险因子信息表 2.反黄牛介入后规则集
	  ,'af'
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.scalperscore --反黄牛风险评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.scalpercodetype,'\'','') as codetype --规则代码(删除字段里面所有单引号)
      ,a.scalperscore --反黄牛风险评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
  from ch_zjc.clmbusi_prplreversegraftinfo a --反嫁接风险因子信息表
 where a.dml_type <> 'D') aa
lateral view explode(split(aa.codetype,',')) myTable as rulecode) aaa
inner join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codetype
where b.dml_type <> 'D'
union
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.sumscalperrulescore as score --规则集评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname as rulename --规则名称
      ,'2' as flag --数据来源标识 1.反嫁接风险因子信息表 2.反黄牛介入后规则集
	  ,'af'
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.sumscalperrulescore --规则集评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.sumscalperrulefactor,'\'','') as sumscalperrulefactor --规则代码(删除字段里面所有单引号)
      ,a.sumscalperrulescore --规则集评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
  from ch_zjc.clmbusi_prplantiscalper a --反黄牛介入后规则集
 where a.dml_type <> 'D') aa
lateral view explode(split(aa.sumscalperrulefactor,',')) myTable as rulecode) aaa
inner join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codecode
where lower(b.codetype) = 'costomscalperfactor_af' --人伤反黄牛
and b.dml_type <> 'D'
"

query_2="
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.score --反嫁接风险评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname as rulename --规则名称
      ,'1' as flag --数据来源标识 1.反嫁接风险因子信息表 2.自定义反嫁接规则集表
	  ,'raf'
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.score --反嫁接风险评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.codetype,'\'','') as codetype --规则代码(删除字段里面所有单引号)
      ,a.score --反嫁接风险评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
  from ch_zjc.clmbusi_prplreversegraftinfo a --反嫁接风险因子信息表
 where a.score >= 810
   and a.dml_type <> 'D') aa
lateral view explode(split(aa.codetype,',')) myTable as rulecode) aaa
inner join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codetype
where b.dml_type <> 'D'
union
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.sumgraftrulescore as score --规则集评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname as rulename --规则名称
      ,'2' as flag --数据来源标识 1.反嫁接风险因子信息表 2.自定义反嫁接规则集表
	  ,'raf'
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.sumgraftrulescore --规则集评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.tiggergraftfactors,'\'','') as tiggergraftfactors --规则代码(删除字段里面所有单引号)
      ,a.sumgraftrulescore --规则集评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
  from ch_zjc.clmbusi_prplreversegraftruleinfo a --自定义反嫁接规则集表
 where a.sumgraftrulescore >= 70
   and a.dml_type <> 'D') aa
lateral view explode(split(aa.tiggergraftfactors,',')) myTable as rulecode) aaa
inner join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codecode
where lower(b.codetype) = 'costomgraftfactor' --人伤反嫁接
and b.dml_type <> 'D'
"

query_3="
select 
Id              
,Regist_No       
,Rule_Cd         
,Score           
,Inserthis_Dttm  
,Operaterhis_Dttm
,Rule_Nm         
,Etl_Src_Cd      
,Etl_Src_Type   
,'I'                                                                         as etl_stat_cd                 --数据状态代码
,''                                                                          as etl_sys_cd                  --数据来源系统代码
,'CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh'                        as etl_job                     --Etl脚本名
,'clmbusi_prplreversegraftinfo'                                              as etl_src                     --源表名
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间

from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_01 
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-人伤反黄牛检测规则基本信息"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-人伤反嫁接检测规则基本信息"   ${logfile}
Insert_Append "${query_2}" "${tmp_table_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-数据插入落地表"   ${logfile}
Insert_Overwrite "${query_3}" "${table}" "${logfile}" "${source_para}"

Shlog "INFO" "CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "人伤反黄牛反嫁接检测规则基本信息"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

