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
currenttime=${v_beg_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1="ch_zzt_zhlp_dev" ##脚本所落地库定义
owner_2="ch_zyy_zhlp_dev" ##脚本所落地库定义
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
query_13="
select 'ZHLP_0221' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       sum(summanhourfee) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and part_zone=date_format(current_date,'yyyyMMdd')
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
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and part_zone=date_format(current_date,'yyyyMMdd')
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
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and part_zone=date_format(current_date,'yyyyMMdd')
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode

union all

select 'ZHLP_0219' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(date_sub('${currenttime}',1)) as statistic_time,     --统计时间
       count(distinct itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
   and part_zone=date_format(current_date,'yyyyMMdd')
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode
"

query_14="
select 'ZHLP_0221' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       sum(summanhourfee) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and part_zone=date_format(current_date,'yyyyMMdd')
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
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and part_zone=date_format(current_date,'yyyyMMdd')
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
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and part_zone=date_format(current_date,'yyyyMMdd')
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode

union all

select 'ZHLP_0219' as quota_code,                                    --指标代码
       '' as quota_code_name,                                        --指标名称
       last_day(add_months(date_sub('${currenttime}',1),-12)) as statistic_time,     --统计时间
       count(distinct itemid) as statistic_num,                           --统计值
       t.certa_comcode as comcode,                                  --所属机构代码
       current_timestamp  as crt_time                                --数据处理时间
  from ${owner_1}.claim_car_loss_approval_itemid t
     where t.verifyflag in ('1', '3') --核损状态   核损通过
   and to_date(t.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(t.verifyenddate)<= add_months(date_sub('${currenttime}',1),-12)
   and part_zone=date_format(current_date,'yyyyMMdd')
   and nvl(certa_comcode,'') != ''
group by t.certa_comcode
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


Shlog "INFO" "query_13"   ${logfile}
Insert_Overwrite "${query_13}" "${tmp_table_zyy}" "${logfile}" "${source_para}"


Shlog "INFO" "query_14"   ${logfile}
Insert_Append "${query_14}" "${tmp_table_zyy}" "${logfile}" "${source_para}"


Shlog "INFO" "query_10-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_10}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${tmp_table_send}" "${source_para}"


Shlog "INFO" "query_12-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_12}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
#Send_Json "CLAIM_QUOTA_BUSINESS_01" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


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


