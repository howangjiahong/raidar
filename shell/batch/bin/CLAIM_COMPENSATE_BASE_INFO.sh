#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_COMPENSATE_BASE_INFO.sh
#脚本功能:      宽表-计算书-宽表生成逻辑
#编写人  :      hebinfeng
#编写日期:      2020-09-18
#修改记录:
# sh CLAIM_COMPENSATE_BASE_INFO.sh -s 2020-09-17 -e 2020-09-17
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
table_tmp_1="${owner_1}.tmp_claim_compensate_base_info_1"
table="${owner_1}.claim_compensate_base_info"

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


# 创建临时表
query_0="
create table if not exists ${table_tmp_1} 
(
     registno                       string        comment '案件号'
    ,policy_comcode                 string        comment '承保机构'
    ,underwriteenddate              string        comment '核赔完成日期'
    ,underwriteflag                 string        comment '核赔标识 1核赔通过 3核赔自动通过'
    ,auto_underwriteenddate         string        comment '自动核赔完成日期'
    ,auto_underwriteflag            string        comment '3核赔自动通过'
)
stored as parquet
;

"

#插入自动核赔
query_1="
select clmbusi_prplcompensate.registno               as registno--报案号
      ,''                                            as policy_comcode--承保机构
      ,''                                            as underwriteenddate
      ,''                                            as underwriteflag
      ,clmbusi_prplcompensate.underwriteenddate      as auto_underwriteenddate--核赔完成日期
      ,'1'                                           as auto_underwriteflag
  from (select registno, --报案号
        underwriteenddate, --理算完成时间
        underwriteflag,
        compensateno,
        validstatus,
        row_number() over(partition by registno order by underwriteenddate desc) nn
   from ch_zjc.clmbusi_prplcompensate
   where dml_type<>'D'
   and underwriteflag = '3' ----核赔标志 1核赔通过 2核赔不通过 3核赔自动通过
   and validstatus is null --有效理算书
   and compensatemode not in ('7', '14') --剔除计算书发起方式为批赔和待查勘费数据
   ) clmbusi_prplcompensate --案件赔款计算书表
 inner join ch_zjc.clmbusi_prplregist --案件基本信息表
    on clmbusi_prplcompensate.registno = clmbusi_prplregist.registno
 where clmbusi_prplcompensate.nn = 1
   and clmbusi_prplregist.dml_type<>'D'
"
#插入核赔
query_2="
select clmbusi_prplcompensate.registno              as registno--报案号
      ,''                                           as policy_comcode--承保机构
      ,clmbusi_prplcompensate.underwriteenddate     as underwriteenddate
      ,'1'                                          as underwriteflag
      ,''                                           as auto_underwriteenddate--核赔完成日期
      ,''                                           as auto_underwriteflag
  from (select registno, --报案号
        underwriteenddate, --理算完成时间
        underwriteflag,
        compensateno,
        validstatus,
        row_number() over(partition by registno order by underwriteenddate desc) nn
   from ch_zjc.clmbusi_prplcompensate
   where dml_type<>'D'
   and underwriteflag in ('1','3') ----核赔标志 1核赔通过 2核赔不通过 3核赔自动通过
   and validstatus is null --有效理算书
   and compensatemode not in ('7', '14') --剔除计算书发起方式为批赔和待查勘费数据
   ) clmbusi_prplcompensate --案件赔款计算书表
 inner join ch_zjc.clmbusi_prplregist --案件基本信息表
    on clmbusi_prplcompensate.registno = clmbusi_prplregist.registno
 where clmbusi_prplcompensate.nn = 1
   and clmbusi_prplregist.dml_type<>'D' 
"

#插入承保机构
query_3="
select clmbusi_prplregist.registno                  as registno--报案号
      ,clmbusi_prplregist.comcode                   as policy_comcode--承保机构
      ,''                                           as underwriteenddate
      ,''                                           as underwriteflag
      ,''                                           as auto_underwriteenddate--核赔完成日期
      ,''                                           as auto_underwriteflag
  from ch_zjc.clmbusi_prplregist
inner join (select registno, --报案号
        row_number() over(partition by registno order by underwriteenddate desc) nn
   from ch_zjc.clmbusi_prplcompensate
   where dml_type<>'D'
   and validstatus is null --有效理算书
   and compensatemode not in ('7', '14') --剔除计算书发起方式为批赔和待查勘费数据
   ) clmbusi_prplcompensate --案件赔款计算书表
   on clmbusi_prplregist.registno = clmbusi_prplcompensate.registno
    where clmbusi_prplregist.dml_type <> 'D'   --案件基本信息表 
    and clmbusi_prplcompensate.nn=1
"

#融合字段到分区表
query_4="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
      registno                                                  as registno
     ,concat_ws('',collect_set(policy_comcode))                 as policy_comcode--承保机构
     ,concat_ws('',collect_set(underwriteenddate))              as underwriteenddate
     ,concat_ws('',collect_set(underwriteflag))                 as underwriteflag
     ,concat_ws('',collect_set(auto_underwriteenddate))         as auto_underwriteenddate--核赔完成日期
     ,concat_ws('',collect_set(auto_underwriteflag))            as auto_underwriteflag
     ,'I'                                                       as etl_stat_cd   
     ,''                                                        as etl_sys_cd    
     ,'CLAIM_COMPENSATE_BASE_INFO.sh'                           as etl_job       
     ,'rplcompensate,prplregist'                                as etl_src       
     ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')      as etl_inst_dttm 
     ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')      as etl_upd_dttm  
from ${table_tmp_1}
group by registno
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-插入字段-报案号 自动核赔 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-插入字段-报案号 核赔 到临时表"   ${logfile}
Insert_Append "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-插入字段-报案号 承保机构 到临时表"   ${logfile}
Insert_Append "${query_3}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-宽表-计算书-融合字段到分区表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_COMPENSATE_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-计算书-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

