#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_DWS_APPROVED_PERSONNUM.sh
#脚本功能:      月均核损完成任务数（人）
#编写人  :      chengyang
#编写日期:      2020-20-24 初次编写的日期           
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
monthage=`date -d "$v_end_date -31 day" +%Y%m%d`
month_first=`get_month_first $v_end_date`  ##月初
part_zone=${v_end_date//-/}
currenttime=${v_end_date}


owner_1="ch_zzt_zhlp" ##脚本所落地库定义
owner_2="ch_zyy_zhlp" ##脚本所落地库定义


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_claim_dws_approved_personnum_1="${owner_1}.tmp_claim_dws_approved_personnum_1"
tmp_claim_dws_approved_personnum_part="${owner_2}.tmp_claim_dws_approved_personnum_part"
tmp_claim_dws_approved_personnum_send="${owner_2}.tmp_claim_dws_approved_personnum_send"
table="${owner_2}.claim_dws_approved_personnum"

#############################
# 输出日志
# 日志路径： eg:..../bigdata_mis/mis/log/20190420/Develope_Templatel/Develope_Templatel.12345.log
#############################
mkdir -p ${SRC_LOG_PATH}/${tbdate}/
logfile=${SRC_LOG_PATH}/${tbdate}/${sh_name%%.*}.$$.log

#############################
# 获取特定日期,用到即可放开注释
#############################
v_month_first=`get_month_first $v_beg_date`  ##月初
##v_month_end=`get_month_end $v_beg_date`  ##月末
v_year_first=`get_year_first $v_beg_date`   ##年初
##v_month_first_lstm=`get_lastmonth_first $v_beg_date` ##上月初
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
##v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################
    
#############################
# SQL语句赋值
#############################
#说明query功能
#临时数据处理
query_1="
select prplpersonlossapproval.lossapprovalid,                                   --定损单ID
       prpduser.comcode                                                         --机构代码
  from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval             --理赔涉案人员标的定核损任务主表
 inner join  ch_zjc.clmbusi_prpduser prpduser                                   --员工代码表
  on prplpersonlossapproval.lossapprovalcode =prpduser.usercode                 
 where prplpersonlossapproval.verifyflag in ('1', '3')                          -- 核损标志 (0初始值/1通过/2不通过/3 自动核损通过/8已经被核损过/9待核损)
    and prplpersonlossapproval.dml_type<>'D'
    and prpduser.dml_type<>'D'
    and (
        case when month(current_date)=1
             then prplpersonlossapproval.verifyenddate < date_format(current_date,'yyyy-MM') and prplpersonlossapproval.verifyenddate >= '${v_year_first_lst}'
             else prplpersonlossapproval.verifyenddate < date_format(current_date,'yyyy-MM') and prplpersonlossapproval.verifyenddate >= '${v_year_first}'
             end --如果当前月份是1月份，就取去年全年时间的数据，如果不是1月份，就是当年一月份到上一个月份所有的数据
        )
"
# 数据插入part表
query_2="
select 
      date_format(last_day(add_months(current_date,-1)),'yyyy-MM-dd') as verifyenddate
      ,aa.comcode                                                      as comcode         --机构代码
      ,aa.task_num                                                     as task_num
      ,employee_company.cmpn_nm                                        as comname         --机构中文名称
      ,employee_company.levl_1_cmpn_no                                 as comcode1        --分公司代码 
      ,employee_company.levl_1_cmpn_nm                                 as comname1        --分公司中文名称
      ,employee_company.levl_2_cmpn_no                                 as comcode2        --分公司代码 
      ,employee_company.levl_2_cmpn_nm                                 as comname2        --分公司中文名称
      ,employee_company.levl_3_cmpn_no                                 as comcode3        --中支公司代码 
      ,employee_company.levl_3_cmpn_nm                                 as comname3        --中支公司中文名称
      ,employee_company.levl_4_cmpn_no                                 as comcode4        --四级机构代码 
      ,employee_company.levl_4_cmpn_nm                                 as comname4        --四级机构中文名称
      ,employee_company.levl_5_cmpn_no                                 as comcode5        --五级机构代码 
      ,employee_company.levl_5_cmpn_nm                                 as comname5        --五级机构中文名称
      ,employee_company.levl_6_cmpn_no                                 as comcode6        --六级机构代码 
      ,employee_company.levl_6_cmpn_nm                                 as comname6        --六级机构中文名称
      ,t_pub_policy_region_cfg.province_code                           as province_code   --行政区_省代码
      ,t_pub_policy_region_cfg.city_code                               as city_code       --行政区_市代码
      ,t_pub_policy_region_cfg.county_code                             as county_code     --行政区_区代码
      ,'I'                                                             as etl_stat_cd     --数据状态代码
      ,''                                                              as etl_sys_cd      --数据来源系统代码
      ,''                                                              as etl_job         --Etl脚本名
      ,''                                                              as etl_src         --源表名
      ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')            as etl_inst_dttm   --记录插入时间（YYYY-MM-DD HH:MM:SS）
      ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')            as etl_upd_dttm    --数据更新时间（YYYY-MM-DD HH:MM:SS）
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(select 
      comcode                                                          as comcode
     ,count(1)                                                         as task_num   --如果当前月份是1月份，分母直接为12，如果不是1月份，就是当前月份减掉1
from ${owner_1}.tmp_claim_dws_approved_personnum_1
group by comcode) aa
left join ${owner_2}.employee_company_structure_bussiness_A employee_company
    on  employee_company.company_no=aa.comcode
 left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
  on employee_company.company_no = t_pub_policy_region_cfg.org_code
" 
# 数据插入send表
query_3="
alter table ${tmp_claim_dws_approved_personnum_send} drop if exists partition(part_zone='${v_monthday_lstm//-/}');
alter table ${tmp_claim_dws_approved_personnum_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_claim_dws_approved_personnum_send} partition(part_zone='${part_zone}') 
select 
     a.verifyenddate
    ,a.comcode        
    ,a.task_num
    ,a.comname        
    ,a.comcode1       
    ,a.comname1       
    ,a.comcode2       
    ,a.comname2       
    ,a.comcode3       
    ,a.comname3       
    ,a.comcode4       
    ,a.comname4       
    ,a.comcode5       
    ,a.comname5       
    ,a.comcode6       
    ,a.comname6       
    ,a.province_code  
    ,a.city_code      
    ,a.county_code    
    ,'D'as etl_stat_cd    
    ,a.etl_sys_cd     
    ,a.etl_job        
    ,a.etl_src        
    ,a.etl_inst_dttm  
    ,a.etl_upd_dttm   
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (select * from ${table} where part_zone = '${month_first//-/}' or part_zone = '${part_zone}') a
left join ${tmp_claim_dws_approved_personnum_part} b
on a.verifyenddate = b.verifyenddate and a.comcode = b.comcode
where b.verifyenddate is null and b.comcode is null
union all
select 
     verifyenddate
    ,comcode        
    ,task_num
    ,comname        
    ,comcode1       
    ,comname1       
    ,comcode2       
    ,comname2       
    ,comcode3       
    ,comname3       
    ,comcode4       
    ,comname4       
    ,comcode5       
    ,comname5       
    ,comcode6       
    ,comname6       
    ,province_code  
    ,city_code      
    ,county_code    
    ,etl_stat_cd    
    ,etl_sys_cd     
    ,etl_job        
    ,etl_src        
    ,etl_inst_dttm  
    ,etl_upd_dttm   
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_claim_dws_approved_personnum_part}
"

# 数据插入结果表
query_4="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
       verifyenddate
    ,comcode        
    ,task_num
    ,comname        
    ,comcode1       
    ,comname1       
    ,comcode2       
    ,comname2       
    ,comcode3       
    ,comname3       
    ,comcode4       
    ,comname4       
    ,comcode5       
    ,comname5       
    ,comcode6       
    ,comname6       
    ,province_code  
    ,city_code      
    ,county_code    
    ,etl_stat_cd    
    ,etl_sys_cd     
    ,etl_job        
    ,etl_src        
    ,etl_inst_dttm  
    ,etl_upd_dttm   
    ,rowlock
from  ${tmp_claim_dws_approved_personnum_part}
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-生成清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_claim_dws_approved_personnum_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-生成清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${tmp_claim_dws_approved_personnum_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-生成send数据"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${tmp_claim_dws_approved_personnum_send}" "${source_para}"

Shlog "INFO" "query_4-生成月均数据汇总"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_DWS_APPROVED_PERSONNUM" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


#############
##生成最终结果表
#############
Shlog "INFO" "月均核损完成任务数（人）"   ${logfile}
Shlog "INFO" "CLAIM_DWS_APPROVED_PERSONNUM.sh"   ${logfile}

Refresh_Table "${owner_1}" "${tmp_claim_dws_approved_personnum_1}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

