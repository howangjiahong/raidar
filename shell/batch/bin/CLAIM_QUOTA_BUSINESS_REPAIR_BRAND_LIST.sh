#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh
#脚本功能:      修理厂维修结构，空投，倒挂，单店成本清单
#编写人  :      liyang
#编写日期:      2020-10-20 初次编写的日期           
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
table_list_tmp="${owner_2}.TMP_CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST"
table_tmp_send="${owner_2}.TMP_CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST_SEND"  
table="${owner_2}.CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST"

#############################
# 输出日志
# 日志路径： eg:..../bigdata_zhlp/zhlp/log/20190420/Develope_Templatel.12345.log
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
v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################

#空投，倒挂特殊处理时间,由于有数据1月底更新，1月统计上年累计数据
special_date=`date -d "$v_month_first" +%m`

special_beg_date="${v_year_first}"
special_end_date="${v_end_date}"

if [ $special_date = "01" ];
      then
      Shlog "INFO" "年初日期，空投、倒挂使用上年截至年末日期统计"   ${logfile}
      special_beg_date="$v_year_first_lst"
      special_end_date="$v_year_end_lst"

else 
      Shlog "INFO" "正常日期，空投、倒挂使用今年截至上月日期统计"   ${logfile}
      special_beg_date="$v_year_first"
      special_end_date="$v_month_end"
fi





#############################
# SQL语句赋值
#############################
#说明query功能

# 创建临时表
query_0="
create table if not exists ${table_list_tmp}(
Stat_Dt                     string,         --统计时间
Quota_Type                  string,         --指标分类
Garg_No                     string,         --修理厂代码
Garg_Nm                     string,         --修理厂名称
RuleValidStatus             string,         --修理厂状态
Is4s                        String,         --是否4S
Iscooperation               String,         --是否合作
Cooperate_Type              String,         --合作类型
channel_Cd                  String,         --渠道代码
channel_Nm                  String,         --渠道名称
Org_Cd                      String,         --所属机构
ItemId_Num                  double,         --定损台次
Sum_Fee_Amt_W               double,         --定损总金额(万)/定损单数量
Sum_Chgcomp_Fee_W           double,         --定损换件数
Sum_Loss_Amt                double,         --定损换件合计(万)
Sum_Man_Hour_Price_W        double,         --单店价格指数/单店配件指数
Sum_Man_Hour_Amt_W          double,         --工时合计(万)
Sum_Man_Hour_Rate           double,         --工时折率
Premium_Amt_W               double,         --统计保费（万）
WeiBao_Rate                 double,         --维保比(年化)
Paid_Rate                   double,         --历年赔付率
Resource_replacement        String,         --资源置换
Area_Part_Index             double,         --区域配件指数
Part_Index_Status           String,         --单店配件指数超标
Man_Hour_Status             String,         --单店工时折率超标
Org_No_1                    string,         --地区代码
Org_No_2                    string,         --二级机构代码
Org_No_3                    string,         --三级机构代码
Org_No_4                    string,         --四级机构代码
Org_No_5                    string,         --五级机构代码
Org_No_6                    string,         --六级机构代码
Prvc_Cd                     string,         --行政区_省代码
City_Cd                     string,         --行政区_市代码
Coty_Cd                     string,         --行政区_区代码
Etl_Stat_Cd                 string,         --数据状态代码
Etl_Sys_Cd                  string,         --数据来源系统代码
Etl_Job                     string,         --Etl脚本名
Etl_Src                     string,         --源表名
Etl_Inst_Dttm               string,         --记录插入时间
Etl_Upd_Dttm                string,         --数据更新时间
rowlock                     String
) 
STORED AS PARQUET
"

#维修结构清单
query_1="
select
 to_date(date_sub('${currenttime}',1))                                  AS Stat_Dt
,'REPAIR_STRUETURE'                                                     AS Quota_Type
,t1.Garg_No                                                             AS Garg_No                 -- '修理厂代码'
,t1.Garg_Nm                                                             AS Garg_Nm                 -- '修理厂名称'
,case when t1.RuleValidStatus='1' then '有效' else '无效' end            AS RuleValidStatus         -- '修理厂状态'
,t1.Is4s                                                                AS Is4s                    -- '修理厂类型'
,case when t1.Iscooperation='1' then '合作' else '非合作' end            AS Iscooperation           -- '是否合作厂'
,t1.Cooperate_Type                                                      AS Cooperate_Type          -- '合作类型'
,''                                                                     AS channel_Cd              -- '渠道代码'
,''                                                                     AS channel_Nm              -- '渠道名称'
,t1.comcode                                                             AS Org_Cd                  -- '归属机构代码'
,t2.ItemId_Num                                                          AS ItemId_Num              -- '定损台次'
,t2.Sum_Fee_Amt_W                                                       AS Sum_Fee_Amt_W           -- '定损总金额(万)'
,t2.SQ                                                                  AS Sum_Chgcomp_Fee_W       -- '定损换件数'
,t2.Sum_Chgcomp_Fee_W                                                   AS Sum_Loss_Amt            -- '定损换件合计(万)'
,t5.Sum_Man_Hour_Price_W                                                AS Sum_Man_Hour_Price_W    -- '单店价格指数'
,t2.Sum_Man_Hour_Fee_W                                                  AS Sum_Man_Hour_Amt_W      -- '工时合计(万)'
,t2.Discount_Loss_Amt/t2.Discount_Refer_Amt                             AS Sum_Man_Hour_Rate       -- '工时折率'
,0                                                                      AS Premium_Amt_W           
,0                                                                      AS WeiBao_Rate             
,0                                                                      AS Paid_Rate               
,''                                                                     AS Resource_replacement    
,0                                                                      AS Area_Part_Index         
,''                                                                     AS Part_Index_Status       
,''                                                                     AS Man_Hour_Status         
,employee_company.levl_1_cmpn_no                                        As Org_No_1                 --地区代码
,employee_company.levl_2_cmpn_no                                        As Org_No_2                 --二级机构代码
,employee_company.levl_3_cmpn_no                                        As Org_No_3                 --三级机构代码
,employee_company.levl_4_cmpn_no                                        As Org_No_4                 --四级机构代码
,employee_company.levl_5_cmpn_no                                        As Org_No_5                 --五级机构代码
,employee_company.levl_6_cmpn_no                                        As Org_No_6                 --六级机构代码
,t_pub_policy_region_cfg.province_code                                  As Prvc_Cd                  --行政区_省代码
,t_pub_policy_region_cfg.city_code                                      As City_Cd                  --行政区_市代码
,t_pub_policy_region_cfg.county_code                                    As Coty_Cd                  --行政区_区代码
,'I'                                                                    AS Etl_Stat_Cd             
,''                                                                     AS Etl_Sys_Cd              
,'CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh'                            AS Etl_Job                 
,'${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO'                         AS Etl_Src                 
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Inst_Dttm           
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Upd_Dttm
,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')            AS rowlock            
from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO t1
inner join (
    select
        Garg_No
        ,comcode
        ,SUM(ItemId_Num)                AS ItemId_Num
        ,SUM(Sum_Fee_Amt_W)             AS Sum_Fee_Amt_W
        ,SUM(Sum_Chgcomp_Fee_W)         AS Sum_Chgcomp_Fee_W
        ,SUM(SQ)                        AS SQ
        ,SUM(FZ)                        AS FZ
        ,SUM(FM)                        AS FM
        ,SUM(Sum_Man_Hour_Fee_W)        AS Sum_Man_Hour_Fee_W
        ,SUM(Discount_Loss_Amt)         AS Discount_Loss_Amt
        ,SUM(Discount_Refer_Amt)        AS Discount_Refer_Amt
    from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
    where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
    group by Garg_No,comcode
    )t2
on t1.Garg_No = t2.Garg_No
and t1.comcode = t2.comcode
left join(
         select
           Garg_No                      AS Garg_No
          ,sum(Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity)) AS Sum_Man_Hour_Price_W
    from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX
    where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
    and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
    and Sum_Loss_Apprv_Unit_Amt > 0
    group by Garg_No
)t5
on t1.Garg_No = t5.Garg_No
left join ${owner_2}.employee_company_structure_bussiness_A employee_company
  on  employee_company.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
  on employee_company.company_no = t_pub_policy_region_cfg.org_code
 "
#空投清单
query_2="
select
 to_date(date_sub('${currenttime}',1))                                  AS Stat_Dt
,'AIR_DROP'                                                             AS Quota_Type
,t1.Garg_No                                                             AS Garg_No                 -- '修理厂代码'
,t1.Garg_Nm                                                             AS Garg_Nm                 -- '修理厂名称'
,case when t1.RuleValidStatus='1' then '有效' else '无效' end            AS RuleValidStatus         -- '修理厂状态'
,t1.Is4s                                                                AS Is4s                    -- '修理厂类型'
,case when t1.Iscooperation='1' then '合作' else '非合作' end            AS Iscooperation           -- '是否合作厂'
,t1.Cooperate_Type                                                      AS Cooperate_Type          -- '合作类型'
,''                                                                     AS channel_Cd              -- '渠道代码'
,''                                                                     AS channel_Nm              -- '渠道名称'
,t1.comcode                                                             AS Org_Cd                  -- '归属机构代码'
,t2.ItemId_Num                                                          AS ItemId_Num              -- '定损台次'
,t2.Sum_Fee_Amt_W                                                       AS Sum_Fee_Amt_W           -- '定损总金额(万)'
,0                                                                      AS Sum_Chgcomp_Fee_W       -- '定损换件数'
,0                                                                      AS Sum_Loss_Amt            -- '定损换件合计(万)'
,0                                                                      AS Sum_Man_Hour_Price_W    -- '单店价格指数'
,0                                                                      AS Sum_Man_Hour_Amt_W      -- '工时合计(万)'
,0                                                                      AS Sum_Man_Hour_Rate       -- '工时折率'
,t1.Premium/10000                                                       AS Premium_Amt_W           -- '统计保费'
,t1.WeiBao_Rate                                                         AS WeiBao_Rate             -- '维保比'
,t1.Paid_Rate                                                           AS Paid_Rate               -- '赔付率'
,'空投'                                                                 AS Resource_replacement    -- '资源置换'
,0                                                                      AS Area_Part_Index         
,''                                                                     AS Part_Index_Status       
,''                                                                     AS Man_Hour_Status         
,employee_company.levl_1_cmpn_no                                        As Org_No_1                --地区代码
,employee_company.levl_2_cmpn_no                                        As Org_No_2                --二级机构代码
,employee_company.levl_3_cmpn_no                                        As Org_No_3                --三级机构代码
,employee_company.levl_4_cmpn_no                                        As Org_No_4                --四级机构代码
,employee_company.levl_5_cmpn_no                                        As Org_No_5                --五级机构代码
,employee_company.levl_6_cmpn_no                                        As Org_No_6                --六级机构代码
,t_pub_policy_region_cfg.province_code                                  As Prvc_Cd                 --行政区_省代码
,t_pub_policy_region_cfg.city_code                                      As City_Cd                 --行政区_市代码
,t_pub_policy_region_cfg.county_code                                    As Coty_Cd                 --行政区_区代码
,'I'                                                                    AS Etl_Stat_Cd             
,''                                                                     AS Etl_Sys_Cd              
,'CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh'                            AS Etl_Job                 
,'${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO'                         AS Etl_Src                 
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Inst_Dttm           
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Upd_Dttm 
,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')            AS rowlock            
from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO t1
inner join (
    select
    Garg_No
    ,comcode
    ,SUM(ItemId_Num)                    AS ItemId_Num
    ,SUM(Sum_Fee_Amt_W)                 AS Sum_Fee_Amt_W
    from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO
    where to_date(Verip_Final_Dttm) between  '${special_beg_date}' and date_sub('${special_end_date}',1)
    group by  Garg_No,Is4s,comcode
    ) t2
on t1.Garg_No = t2.Garg_No
and t1.comcode = t2.comcode
left join ${owner_2}.employee_company_structure_bussiness_A employee_company
  on  employee_company.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
  on employee_company.company_no = t_pub_policy_region_cfg.org_code
where t1.SUMLOSSAPPROVAL > 0 and t1.premium <= 0
"
#倒挂清单
query_3="
select
 to_date(date_sub('${currenttime}',1))                                  AS Stat_Dt
,'UPSIDE_DOWN'                                                          AS Quota_Type
,t1.Garg_No                                                             AS Garg_No                 -- '修理厂代码'
,t1.Garg_Nm                                                             AS Garg_Nm                 -- '修理厂名称'
,case when t1.RuleValidStatus='1' then '有效' else '无效' end            AS RuleValidStatus         -- '修理厂状态'
,t1.Is4s                                                                AS Is4s                    -- '修理厂类型'
,case when t1.Iscooperation='1' then '合作' else '非合作' end           AS Iscooperation           -- '是否合作厂'
,t1.Cooperate_Type                                                      AS Cooperate_Type          -- '合作类型'
,''                                                                     AS channel_Cd              -- '渠道代码'
,''                                                                     AS channel_Nm              -- '渠道名称'
,t1.comcode                                                             AS Org_Cd                  -- '归属机构代码'
,t2.ItemId_Num                                                          AS ItemId_Num              -- '定损台次'
,t2.Sum_Fee_Amt_W                                                       AS Sum_Fee_Amt_W           -- '定损总金额(万)'
,0                                                                      AS Sum_Chgcomp_Fee_W       -- '定损换件数'
,0                                                                      AS Sum_Loss_Amt            -- '定损换件合计(万)'
,0                                                                      AS Sum_Man_Hour_Price_W    -- '单店价格指数'
,0                                                                      AS Sum_Man_Hour_Amt_W      -- '工时合计(万)'
,0                                                                      AS Sum_Man_Hour_Rate       -- '工时折率'
,t1.Premium/10000                                                       AS Premium_Amt_W           
,t1.WeiBao_Rate                                                         AS WeiBao_Rate             
,t1.Paid_Rate                                                           AS Paid_Rate               
,'倒挂'                                                                 AS Resource_replacement    
,0                                                                      AS Area_Part_Index         
,''                                                                     AS Part_Index_Status       
,''                                                                     AS Man_Hour_Status         
,employee_company.levl_1_cmpn_no                                        As Org_No_1                --地区代码
,employee_company.levl_2_cmpn_no                                        As Org_No_2                --二级机构代码
,employee_company.levl_3_cmpn_no                                        As Org_No_3                --三级机构代码
,employee_company.levl_4_cmpn_no                                        As Org_No_4                --四级机构代码
,employee_company.levl_5_cmpn_no                                        As Org_No_5                --五级机构代码
,employee_company.levl_6_cmpn_no                                        As Org_No_6                --六级机构代码
,t_pub_policy_region_cfg.province_code                                  As Prvc_Cd                 --行政区_省代码
,t_pub_policy_region_cfg.city_code                                      As City_Cd                 --行政区_市代码
,t_pub_policy_region_cfg.county_code                                    As Coty_Cd                 --行政区_区代码
,'I'                                                                    AS Etl_Stat_Cd             
,''                                                                     AS Etl_Sys_Cd              
,'CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh'                            AS Etl_Job                 
,'${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO'                         AS Etl_Src                 
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Inst_Dttm           
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                   AS Etl_Upd_Dttm 
,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')            AS rowlock            
from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO t1
inner join (
    select
    Garg_No
    ,comcode
    ,SUM(ItemId_Num)                    AS ItemId_Num
    ,SUM(Sum_Fee_Amt_W)                 AS Sum_Fee_Amt_W
    from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO
    where to_date(Verip_Final_Dttm) between  '${special_beg_date}' and date_sub('${special_end_date}',1) 
    group by  Garg_No,comcode
    ) t2
on t1.Garg_No = t2.Garg_No
and t1.comcode= t2.comcode
left join ${owner_2}.employee_company_structure_bussiness_A employee_company
  on  employee_company.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
  on employee_company.company_no = t_pub_policy_region_cfg.org_code
where t1.WeiBao_Rate > 90
"
#单店成本清单
query_4="
select
 to_date(date_sub('${currenttime}',1))                                                                                        AS Stat_Dt
,'UNIT_COST'                                                                                                                  AS Quota_Type
,t1.Garg_No                                                                                                                   AS Garg_No                 -- '修理厂代码'
,t1.Garg_Nm                                                                                                                   AS Garg_Nm                 -- '修理厂名称'
,case when t1.RuleValidStatus='1' then '有效' else '无效' end                                                                  AS RuleValidStatus         -- '修理厂状态'
,t1.Is4s                                                                                                                      AS Is4s                    -- '修理厂类型'
,case when t1.Iscooperation='1' then '合作' else '非合作' end                                                                  AS Iscooperation           -- '是否合作厂'
,t1.Cooperate_Type                                                                                                            AS Cooperate_Type          -- '合作类型'
,''                                                                                                                           AS channel_Cd              -- '渠道代码'
,''                                                                                                                           AS channel_Nm              -- '渠道名称'
,t1.comcode                                                                                                                   AS Org_Cd                  -- '归属机构代码'
,t2.ItemId_Num                                                                                                                AS ItemId_Num              -- '定损台次'
,t2.Sum_Fee_Amt_W                                                                                                             AS Sum_Fee_Amt_W           -- '定损总金额(万)'
,t2.SQ                                                                                                                        AS Sum_Chgcomp_Fee_W       -- '定损换件数'
,t2.Sum_Chgcomp_Fee_W                                                                                                         AS Sum_Loss_Amt            -- '定损换件合计(万)'
,t5.Sum_Man_Hour_Price_W                                                                                                      AS Sum_Man_Hour_Price_W    -- '单店价格指数'
,t2.Sum_Man_Hour_Fee_W                                                                                                        AS Sum_Man_Hour_Amt_W      -- '工时合计(万)'
,t2.Discount_Loss_Amt/t2.Discount_Refer_Amt                                                                                   AS Sum_Man_Hour_Rate       -- '工时折率'
,0                                                                                                                            AS Premium_Amt_W           
,0                                                                                                                            AS WeiBao_Rate             
,0                                                                                                                            AS Paid_Rate               
,''                                                                                                                           AS Resource_replacement    
,case when t1.Is4S = '4S' then t3.4S_index  else t4.part_index  end                                                           AS Area_Part_Index         
,case 
    when t1.Is4S = '4S' and t5.Sum_Man_Hour_Price_W > t3.4S_index  then '超标' 
    when t1.IS4S = '综修' and t5.Sum_Man_Hour_Price_W > t4.part_index then '超标' 
    else '' end                                                                                                               AS Part_Index_Status       
,case when t2.Discount_Loss_Amt/t2.Discount_Refer_Amt > 1 then '超标' else '' end                                             AS Man_Hour_Status         
,employee_company.levl_1_cmpn_no                                                                                              As Org_No_1                --地区代码
,employee_company.levl_2_cmpn_no                                                                                              As Org_No_2                --二级机构代码
,employee_company.levl_3_cmpn_no                                                                                              As Org_No_3                --三级机构代码
,employee_company.levl_4_cmpn_no                                                                                              As Org_No_4                --四级机构代码
,employee_company.levl_5_cmpn_no                                                                                              As Org_No_5                --五级机构代码
,employee_company.levl_6_cmpn_no                                                                                              As Org_No_6                --六级机构代码
,t_pub_policy_region_cfg.province_code                                                                                        As Prvc_Cd                 --行政区_省代码
,t_pub_policy_region_cfg.city_code                                                                                            As City_Cd                 --行政区_市代码
,t_pub_policy_region_cfg.county_code                                                                                          As Coty_Cd                 --行政区_区代码
,'I'                                                                                                                          AS Etl_Stat_Cd             
,''                                                                                                                           AS Etl_Sys_Cd              
,'CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh'                                                                                  AS Etl_Job                 
,'${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO'                                                                               AS Etl_Src                 
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                                                                         AS Etl_Inst_Dttm           
,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                                                                         AS Etl_Upd_Dttm
,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')                                                                  AS rowlock            
from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO t1
inner join (
     select 
          Garg_No
          ,comcode
          ,SUM(ItemId_Num)              AS ItemId_Num
          ,SUM(Sum_Fee_Amt_W)           AS Sum_Fee_Amt_W
          ,SUM(Sum_Chgcomp_Fee_W)       AS Sum_Chgcomp_Fee_W
          ,SUM(SQ)                      AS SQ
          ,SUM(FZ)                      AS FZ
          ,SUM(FM)                      AS FM
          ,SUM(Sum_Man_Hour_Fee_W)      AS Sum_Man_Hour_Fee_W
          ,SUM(Discount_Loss_Amt)       AS Discount_Loss_Amt
          ,SUM(Discount_Refer_Amt)      AS Discount_Refer_Amt
          from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
     where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
     group by Garg_No,comcode
     )t2
on t1.Garg_No = t2.Garg_No
and t1.comcode = t2.comcode
left join (
     select
           is4s                         AS Is4s
          ,substr(comcode,1,4)          AS comcode
          ,sum(Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity)) AS 4S_index  --4S店价格指数
    from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX
    where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
    and is4s = '4S'
    and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
    and Sum_Loss_Apprv_Unit_Amt > 0
    group by substr(comcode,1,4),is4s
)t3
on substr(t1.comcode,1,4) = t3.comcode
and t1.Is4s = t3.Is4s
left join(
         select
          is4s                          AS Is4s
          ,comcode                      AS comcode
          ,sum(Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity)) AS part_index --区域配件指数
    from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX
    where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
    and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
    and Sum_Loss_Apprv_Unit_Amt > 0
    group by comcode,is4s
)t4
on t1.comcode = t4.comcode
and t1.Is4s = t4.Is4s
left join(
         select
           Garg_No                      AS Garg_No
          ,sum(Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity)) AS Sum_Man_Hour_Price_W
    from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX
    where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
    and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
    and Sum_Loss_Apprv_Unit_Amt > 0
    group by Garg_No
)t5
on   t1.Garg_No = t5.Garg_No
left join ${owner_2}.employee_company_structure_bussiness_A employee_company
  on  employee_company.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
  on employee_company.company_no = t_pub_policy_region_cfg.org_code
"


# 数据插入分区表   投递表
query_5="
alter table ${table_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone = '${part_zone}')
select 
       t1.Stat_Dt
      ,t1.Quota_Type
      ,t1.Garg_No
      ,t1.Garg_Nm
      ,t1.RuleValidStatus
      ,t1.Is4s
      ,t1.Iscooperation
      ,t1.Cooperate_Type
      ,t1.channel_Cd
      ,t1.channel_Nm
      ,t1.Org_Cd
      ,t1.ItemId_Num
      ,t1.Sum_Fee_Amt_W
      ,t1.Sum_Chgcomp_Fee_W
      ,t1.Sum_Loss_Amt
      ,t1.Sum_Man_Hour_Price_W
      ,t1.Sum_Man_Hour_Amt_W
      ,t1.Sum_Man_Hour_Rate
      ,t1.Premium_Amt_W
      ,t1.WeiBao_Rate
      ,t1.Paid_Rate
      ,t1.Resource_replacement
      ,t1.Area_Part_Index
      ,t1.Part_Index_Status
      ,t1.Man_Hour_Status
      ,t1.Org_No_1
      ,t1.Org_No_2
      ,t1.Org_No_3
      ,t1.Org_No_4
      ,t1.Org_No_5
      ,t1.Org_No_6
      ,t1.Prvc_Cd
      ,t1.City_Cd
      ,t1.Coty_Cd
      ,'D' AS Etl_Stat_Cd
      ,t1.Etl_Sys_Cd
      ,t1.Etl_Job
      ,t1.Etl_Src
      ,t1.Etl_Inst_Dttm
      ,t1.Etl_Upd_Dttm
      ,t1.rowlock
from 
(
  select  Stat_Dt
          ,Quota_Type
          ,Garg_No
          ,Garg_Nm
          ,RuleValidStatus
          ,Is4s
          ,Iscooperation
          ,Cooperate_Type
          ,channel_Cd
          ,channel_Nm
          ,Org_Cd
          ,ItemId_Num
          ,Sum_Fee_Amt_W
          ,Sum_Chgcomp_Fee_W
          ,Sum_Loss_Amt
          ,Sum_Man_Hour_Price_W
          ,Sum_Man_Hour_Amt_W
          ,Sum_Man_Hour_Rate
          ,Premium_Amt_W
          ,WeiBao_Rate
          ,Paid_Rate
          ,Resource_replacement
          ,Area_Part_Index
          ,Part_Index_Status
          ,Man_Hour_Status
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
  from ${table} 
  where part_zone = '${part_zone}'
) t1 
left join ${table_list_tmp} t2 
  on t1.Garg_No = t2.Garg_No 
  and t1.Quota_Type = t2.Quota_Type
  and t1.Stat_Dt = t2.Stat_Dt 
where t2.Garg_No is null
union all 
select 
   t1.Stat_Dt
   ,t1.Quota_Type
   ,t1.Garg_No
   ,t1.Garg_Nm
   ,t1.RuleValidStatus
   ,t1.Is4s
   ,t1.Iscooperation
   ,t1.Cooperate_Type
   ,t1.channel_Cd
   ,t1.channel_Nm
   ,t1.Org_Cd
   ,t1.ItemId_Num
   ,t1.Sum_Fee_Amt_W
   ,t1.Sum_Chgcomp_Fee_W
   ,t1.Sum_Loss_Amt
   ,t1.Sum_Man_Hour_Price_W
   ,t1.Sum_Man_Hour_Amt_W
   ,t1.Sum_Man_Hour_Rate
   ,t1.Premium_Amt_W
   ,t1.WeiBao_Rate
   ,t1.Paid_Rate
   ,t1.Resource_replacement
   ,t1.Area_Part_Index
   ,t1.Part_Index_Status
   ,t1.Man_Hour_Status
   ,t1.Org_No_1
   ,t1.Org_No_2
   ,t1.Org_No_3
   ,t1.Org_No_4
   ,t1.Org_No_5
   ,t1.Org_No_6
   ,t1.Prvc_Cd
   ,t1.City_Cd
   ,t1.Coty_Cd
   ,'I' AS Etl_Stat_Cd
   ,t1.Etl_Sys_Cd
   ,t1.Etl_Job
   ,t1.Etl_Src
   ,t1.Etl_Inst_Dttm
   ,t1.Etl_Upd_Dttm
   ,t1.rowlock
from ${table_list_tmp} t1 
"
query_6="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone = '${part_zone}')
select 
   Stat_Dt
   ,Quota_Type
   ,Garg_No
   ,Garg_Nm
   ,RuleValidStatus
   ,Is4s
   ,Iscooperation
   ,Cooperate_Type
   ,channel_Cd
   ,channel_Nm
   ,Org_Cd
   ,ItemId_Num
   ,Sum_Fee_Amt_W
   ,Sum_Chgcomp_Fee_W
   ,Sum_Loss_Amt
   ,Sum_Man_Hour_Price_W
   ,Sum_Man_Hour_Amt_W
   ,Sum_Man_Hour_Rate
   ,Premium_Amt_W
   ,WeiBao_Rate
   ,Paid_Rate
   ,Resource_replacement
   ,Area_Part_Index
   ,Part_Index_Status
   ,Man_Hour_Status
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
from ${table_list_tmp};
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-维修结构清单"   ${logfile}
Insert_Overwrite "${query_1}" "${table_list_tmp}" "${logfile}" "${source_para}"
Shlog "INFO" "query_2-空投清单"       ${logfile}
Insert_Append    "${query_2}" "${table_list_tmp}" "${logfile}" "${source_para}"
Shlog "INFO" "query_3-倒挂清单"       ${logfile}
Insert_Append    "${query_3}" "${table_list_tmp}" "${logfile}" "${source_para}"
Shlog "INFO" "query_4-单店成本清单"   ${logfile}
Insert_Append    "${query_4}" "${table_list_tmp}" "${logfile}" "${source_para}"


Shlog "INFO" "query_5-数据插入投递表"  ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table_tmp_send}"  "${source_para}"

Shlog "INFO" "query_6-数据插入分区表"  ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${table}"  "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh"   ${logfile}
Shlog "INFO" "外修厂维修结构，空投，倒挂，单店成本清单"   ${logfile}

Refresh_Table "${owner_2}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


