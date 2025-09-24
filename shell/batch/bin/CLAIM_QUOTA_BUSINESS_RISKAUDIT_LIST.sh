#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh
#脚本功能:      车物-查勘-风险审核-分先发起-发起率
#                        -风险落实-命中率
#                        -风险滞留-调查滞留率 清单明细
#编写人  :      panwei
#编写日期:      2021-01-22 初次编写的日期           
#修改记录:      sh CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh -s 2021-02-08 -e 2021-02-09             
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
#sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`
part_zone=${v_end_date//-/}
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_zyy="${owner_2}.tmp_claim_quota_business_riskaudit_list_01"
tmp_table_base_info="${owner_1}.claim_regist_base_info"
tmp_table_part="${owner_2}.tmp_claim_quota_business_riskaudit_list_part"
tmp_table_send="${owner_2}.tmp_claim_quota_business_riskaudit_list_send"
table="${owner_2}.claim_quota_business_riskaudit_list"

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
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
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

# 发起率(分子) 清单明细
# 命中率(分子) 清单明细
# 滞留率(分子) 清单明细

query_1="
select  'ZHLP_0272'                             as quota_code                              --指标代码
        ,''                                     as quota_code_name                         --指标名称
        ,date_sub('${currenttime}',1)           as statistic_time                          --统计时间
        ,t1.registno                            as registno                                --报案号
        ,t2.check_comcode                       as check_comcode                           --所属机构代码
        ,t2.checkusername                       as checkusername                           --查勘定损岗姓名
        ,t2.Chk_Emp_Phone                       as Chk_Emp_Phone                           --查勘定损岗电话
        ,t2.checkercode                         as checkercode                             --查勘定损岗工号
        ,0                                      as Estimt_Loss_amt                         --总估损金额
        ,t1.createtime                          as crt_time                                --数据开始时间
        ,t1.endtime                             as end_dttm                                --数据结束时间 
 from   (select registno
                ,createtime
                ,endtime                
          from ${owner_1}.tmp_claim_regist_base_info_10 t1 
         where lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
           and to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
           and to_date(t1.createtime) <= date_sub('${currenttime}',1)  
      group by registno
               ,createtime
               ,endtime   ) t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     -- where   t2.part_zone = '${part_zone}'   
    group by t1.registno    
             ,t2.check_comcode
             ,t2.checkusername
             ,t2.Chk_Emp_Phone
             ,t2.checkercode
             ,t1.createtime                                       
             ,t1.endtime                             
             
union all

select  'ZHLP_0275' as quota_code                                     --指标代码
        ,'' as quota_code_name                                        --指标名称
        ,date_sub('${currenttime}',1) as statistic_time     --统计时间 
        ,t1.registno              as registno                         --报案号
        ,t2.check_comcode         as check_comcode                    --所属机构代码
        ,t2.checkusername         as checkusername                    --查勘定损岗姓名
        ,t2.Chk_Emp_Phone         as Chk_Emp_Phone                    --查勘定损岗电话
        ,t2.checkercode           as checkercode                      --查勘定损岗工号
        ,t2.Estimt_Loss_amt       as Estimt_Loss_amt                  --总估损金额
        ,t1.createtime            as crt_time                         --数据处理时间
        ,t1.endtime               as end_dttm                         --数据结束时间 
 from   (select registno
                ,createtime
                ,endtime                
          from ${owner_1}.tmp_claim_regist_base_info_10 t1 
         where lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
           and to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
           and to_date(t1.createtime) <= date_sub('${currenttime}',1)  
      group by registno
               ,createtime
               ,endtime   )  t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.Claim_Ind = '1'
     --  and   t2.part_zone = '${part_zone}' 
    group by t1.registno       
             ,t2.check_comcode  
             ,t2.checkusername  
             ,t2.Chk_Emp_Phone  
             ,t2.checkercode    
             ,t2.Estimt_Loss_amt
             ,t1.createtime     
             ,t1.endtime        
union all

select  'ZHLP_0277' as quota_code                                     --指标代码
        ,'' as quota_code_name                                        --指标名称
        ,date_sub('${currenttime}',1) as statistic_time     --统计时间 
        ,t1.registno         as registno                              --报案号
        ,t2.check_comcode    as check_comcode                         --所属机构代码
        ,t2.checkusername    as checkusername                         --查勘定损岗姓名
        ,t2.Chk_Emp_Phone    as Chk_Emp_Phone                         --查勘定损岗电话
        ,t2.checkercode      as checkercode                           --查勘定损岗工号
        ,0                   as Estimt_Loss_amt                       --总估损金额
        ,t1.createtime       as crt_time                         --数据处理时间
        ,t1.endtime          as end_dttm                         --数据结束时间 
from   (select registno
                ,createtime
                ,endtime                
          from ${owner_1}.tmp_claim_regist_base_info_10 t1 
         where lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
           and to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
           and to_date(t1.createtime) <= date_sub('${currenttime}',1)
           and (t1.endtime is null or t1.endtime = '') --任务结束时间           
      group by registno
               ,createtime
               ,endtime   ) t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
    -- where   t2.part_zone = '${part_zone}'
    group by  t1.registno     
              ,t2.check_comcode
              ,t2.checkusername
              ,t2.Chk_Emp_Phone
              ,t2.checkercode
              ,t1.createtime              
              ,t1.endtime   

"

# 指标数据插入分区临时表
query_10="
select  t1.statistic_time                     as Stat_Dt      -- 统计时间
       ,t1.registno                           as Regist_No    -- 报案号
       ,t1.quota_code                         as Quota_Type   -- 指标分类 
       ,t1.Estimt_Loss_amt                    as Stat_Num_Amt -- 统计值
       ,t1.checkercode                        as Emp_No       -- 查勘定损岗工号
       ,t1.checkusername                      as Emp_Nm       -- 查勘定损岗姓名
       ,t1.Chk_Emp_Phone                      as Emp_Phone    -- 查勘定损岗电话      
       ,t1.check_comcode                      as Emp_Org_No   -- 所属机构代码
       ,date_format(t1.crt_time
                               ,'yyyy-MM-dd HH:mm:ss')   as Create_Dttm  -- 发起时间
       ,t1.end_dttm                           as End_Dttm     -- 结束时间
       ,t2.levl_1_cmpn_no                     as Org_No_1     -- 地区代码
       ,t2.levl_2_cmpn_no                     as Org_No_2     -- 二级机构代码
       ,t2.levl_3_cmpn_no                     as Org_No_3     -- 三级机构代码
       ,t2.levl_4_cmpn_no                     as Org_No_4     -- 四级机构代码
       ,t2.levl_5_cmpn_no                     as Org_No_5     -- 五级机构代码
       ,t2.levl_6_cmpn_no                     as Org_No_6     -- 六级机构代码
       ,t3.province_code                      as Prvc_Cd      -- 行政区_省代码
       ,t3.city_code                          as City_Cd      -- 行政区_市代码
       ,t3.county_code                        as Coty_Cd      -- 行政区_区代码
       ,'I'                                   as Etl_Stat_Cd
       ,''                                    as Etl_Sys_Cd
       ,'CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh'             as Etl_Job
       ,''                                    as Etl_Src
       ,date_format(current_timestamp
                     ,'yyyy-MM-dd HH:mm:ss')  as Etl_Inst_Dttm
       ,date_format(current_timestamp 
                     ,'yyyy-MM-dd HH:mm:ss')  as Etl_Upd_Dttm
       ,concat(unix_timestamp('${currenttime}'
                     ,'yyyy-MM-dd'),'000')    as rowlock
from ${tmp_table_zyy} t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.check_comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
"

#指标数据插入投递表
query_11="
alter table ${owner_2}.tmp_claim_quota_business_riskaudit_list_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_claim_quota_business_riskaudit_list_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_claim_quota_business_riskaudit_list_send partition(part_zone = '${part_zone}')
select  t1.Stat_Dt      
       ,t1.Regist_No     
       ,t1.Quota_Type    
       ,t1.Stat_Num_Amt  
       ,t1.Emp_No        
       ,t1.Emp_Nm        
       ,t1.Emp_Phone     
       ,t1.Emp_Org_No    
       ,t1.Create_Dttm   
       ,t1.End_Dttm      
       ,t1.Org_No_1      
       ,t1.Org_No_2      
       ,t1.Org_No_3      
       ,t1.Org_No_4      
       ,t1.Org_No_5      
       ,t1.Org_No_6      
       ,t1.Prvc_Cd       
       ,t1.City_Cd       
       ,t1.Coty_Cd       
       ,'D' as Etl_Stat_Cd   
       ,t1.Etl_Sys_Cd    
       ,t1.Etl_Job       
       ,t1.Etl_Src       
       ,t1.Etl_Inst_Dttm 
       ,t1.Etl_Upd_Dttm  
       ,t1.rowlock
from ${owner_2}.claim_quota_business_riskaudit_list t1
left join ${owner_2}.tmp_claim_quota_business_riskaudit_list_part t2 
  on t1.Quota_Type = t2.Quota_Type 
  and t1.Stat_Dt = t2.Stat_Dt 
  and t1.Regist_No = t2.Regist_No 
where t1.part_zone = '${part_zone}' and t2.Quota_Type is null
union all
select t1.Stat_Dt        
       ,t1.Regist_No     
       ,t1.Quota_Type    
       ,t1.Stat_Num_Amt  
       ,t1.Emp_No        
       ,t1.Emp_Nm        
       ,t1.Emp_Phone     
       ,t1.Emp_Org_No    
       ,t1.Create_Dttm   
       ,t1.End_Dttm      
       ,t1.Org_No_1      
       ,t1.Org_No_2      
       ,t1.Org_No_3      
       ,t1.Org_No_4      
       ,t1.Org_No_5      
       ,t1.Org_No_6      
       ,t1.Prvc_Cd       
       ,t1.City_Cd       
       ,t1.Coty_Cd       
       ,'I' as Etl_Stat_Cd   
       ,t1.Etl_Sys_Cd    
       ,t1.Etl_Job       
       ,t1.Etl_Src       
       ,t1.Etl_Inst_Dttm 
       ,t1.Etl_Upd_Dttm
       ,rowlock
from ${owner_2}.tmp_claim_quota_business_riskaudit_list_part t1 
"


#  指标数据插入分区表
query_12="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
select date_sub('${currenttime}',1) as  Stat_Dt        
       ,Regist_No     
       ,Quota_Type    
       ,Stat_Num_Amt  
       ,Emp_No        
       ,Emp_Nm        
       ,Emp_Phone     
       ,Emp_Org_No    
       ,Create_Dttm   
       ,End_Dttm      
       ,Org_No_1      
       ,Org_No_2      
       ,Org_No_3      
       ,Org_No_4      
       ,Org_No_5      
       ,Org_No_6      
       ,Prvc_Cd       
       ,City_Cd       
       ,Coty_Cd       
       ,Etl_Stat_Cd   
       ,Etl_Sys_Cd    
       ,Etl_Job       
       ,Etl_Src       
       ,Etl_Inst_Dttm 
       ,Etl_Upd_Dttm  
       ,rowlock            
from ${owner_2}.tmp_claim_quota_business_riskaudit_list_part
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-指标-ZHLP_0272，发起率(分子) 清单明细 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0275，命中率(分子) 清单明细 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0277，滞留率(分子) 清单明细 数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_10}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_12-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_12}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
 KINIT_PARAM_S=$KINIT_PARAM
 Shlog "INFO" "发送数据到kafka"   ${logfile}
 Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_BUSINESS_RISKAUDIT_LIST.sh"   ${logfile}
Shlog "INFO" "车物-查勘-风险审核指标"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

