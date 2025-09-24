#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_01.sh
#脚本功能:      模型类指标信息
#编写人  :      developers_name liyang
#编写日期:      2020-09-21 初次编写的日期           
#修改记录:                  
###############################################################################

#############################传入参数判断及取值#################################
#get information
run_info="$@"
sh_name=`echo $0|xargs basename`
sevendaysago=`date +%Y%m%d -d '-7 days'`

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
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1="ch_zzt_zhlp_dev" #主题层库
owner_2="ch_zyy_zhlp_dev" #应用层落地库

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_zzt_tmp="${owner_1}.tmp_claim_person_loss_approval_2"
table_regist_tmp="${owner_1}.tmp_claim_regist_base_info_6 "
table_zyy_tmp="${owner_2}.tmp_claim_quota_model_01"
tmp_table_part="${owner_2}.tmp_claim_quota_model_01_part"
tmp_table_send="${owner_2}.tmp_claim_quota_model_01_send"
table="${owner_2}.claim_quota_model_01"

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

# ----XXXXXXXXXXXXXXXXXXXXXXX----14~16 A项目-锁死规则触发率
# --口径描述：当日核损通过曾触发锁死规则任务数（根据定损单号去重）/当日核损通过任务数
# 锁死规则触发任务数（核损口径）
#  A项目-核损完成任务数（车） certa_comcode
#  核损完成任务数（车）  policy_comcode
# ----XXXXXXXXXXXXXXXXXXXXXXX----17 A项目-锁死规则触发任务数
# --口径描述： 当日A项目锁死规则触发任务数
# 锁死规则触发任务数（触发口径）
#  ----XXXXXXXXXXXXXXXXXXXXXXX----85 A项目锁死规则初步检出金额
# --口径描述： 触发锁死规则的时间，触发A项目锁死规则定损单的查勘提交金额
# 锁死规则初步检出金额
query_2="
select 'ZHLP_0037'                            as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')   --核损状态  核损通过
    and t.a_llocking_flag = '1'  --A项目_死锁触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
    and t.part_zone = '20210528'
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate) 

union all 

select 
    'ZHLP_0039'                                 as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')   --核损状态  核损通过
    and t.a_llocking_flag = '1'  --A项目_死锁触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
    and t.part_zone = '20210528'
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate) 
union all 

select 
    'ZHLP_0041'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') 
    and t.a_warning_flag = '1'
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
    and t.part_zone = '20210528'  
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0043'                                as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') 
    and t.a_warning_flag = '1'
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
    and t.part_zone = '20210528'  
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0049'                               as  quota_code
    ,''                                as  quota_code_name
    ,to_date(t.k_date)  as  statistic_time
    ,count(1)                          as  statistic_num
    ,t.certa_comcode                   as  comcode
    ,current_timestamp                      as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.k_flag = '1' --K项目_风险触发状态
    and to_date(t.k_date) = date_sub('${currenttime}',1) 
    and t.verifyflag in ('1','3') 
    and t.part_zone = '20210528' 
 group by 
    t.certa_comcode
    ,to_date(t.k_date)
union all 

select 
    'ZHLP_0051'                        as  quota_code
    ,''                                as  quota_code_name
    ,to_date(t.k_date)  as  statistic_time
    ,count(1)                          as  statistic_num
    ,t.certa_comcode                   as  comcode
    ,current_timestamp                      as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.k_flag = '1' --K项目_风险触发状态
    and to_date(t.k_date) = date_sub('${currenttime}',1) 
    and t.verifyflag in ('1','3') 
    and t.part_zone = '20210528' 
 group by 
    t.certa_comcode
    ,to_date(t.k_date)

"

# ----------------------------------------------------------------------------------------------

########################################## 模型类指标信息结果表

query_10="
select 
    a.quota_code
    ,a.quota_code_name
    ,a.statistic_time
    ,a.statistic_num
    ,a.comcode
    ,b.levl_1_cmpn_no                                      as comcode1
    ,b.levl_2_cmpn_no                                      as comcode2
    ,b.levl_3_cmpn_no                                      as comcode3
    ,b.levl_4_cmpn_no                                      as comcode4
    ,b.levl_5_cmpn_no                                      as comcode5
    ,b.levl_6_cmpn_no                                      as comcode6
    ,c.province_code
    ,c.city_code
    ,c.county_code
    ,date_format(a.crt_time, 'yyyy-MM-dd HH:mm:ss') as crt_time
    ,'I'                                                   as  etl_stat_cd
    ,''                                                    as  etl_sys_cd
    ,'CLAIM_QUOTA_MODEL_01.sh'                             as  etl_job
    ,''                                                    as  etl_src
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_inst_dttm
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_upd_dttm
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_zyy_tmp} a
left join ${owner_2}.employee_company_structure_bussiness_A b
    on a.comcode = b.company_no
left join ${owner_2}.dt_t_pub_policy_region_cfg c
    on  b.company_no = c.org_code
"

# 分区结果表

query_12="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert OVERWRITE table ${table} partition(part_zone='${part_zone}')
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

#装配QUERY到SP函数

Shlog "INFO" "指标-ZHLP_0041 当日-预警规则触发任务数（核损口径） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0043 当日-A项目-预警规则触发任务数（触发口径） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0044 当日-A项目-预警规则检出件数 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0046 当日-A项目预警规则初步检出金额 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0047 当日-A项目预警规则触发总金额 数据插入临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_10}" "${tmp_table_part}" "${logfile}" "${source_para}"

#############
##生成最终结果表
#############
Shlog "INFO" "指标数据插入分区表"   ${logfile}
Insert_Partition "${query_12}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置

Shlog "INFO" "CLAIM_QUOTA_MODEL_01.sh"   ${logfile}
Shlog "INFO" "智慧理赔风险监控与流程监控-模型类基础指标信息数据"   ${logfile}

Refresh_Table "${owner_2}" "${table_zyy_tmp}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################
