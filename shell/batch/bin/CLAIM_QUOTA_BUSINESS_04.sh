#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_04.sh
#脚本功能:      1、外修厂
#                  -维修结构基础数据
#                  -空投基础数据
#                  -倒挂基础数据
#                  -基础数据
#                  -单店成本
#编写人  :      liyang
#编写日期:      2021-10-14 初次编写的日期           
#修改记录:      sh claim_quota_business_04.sh -s 2021-02-07 -e 2021-02-08             

#基础数据表为主表

#定损表同一修理厂存在多条数据，通过IS4S,comcode关联聚合，count计算的时候需要去重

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
owner_3="ccic_edw" ##脚本所落地库定义(源表库名)
#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_zyy="${owner_2}.tmp_claim_quota_business_04_01"
tmp_table_part="${owner_2}.tmp_claim_quota_business_04_part"
tmp_table_send="${owner_2}.tmp_claim_quota_business_04_send"
table="${owner_2}.claim_quota_business_04"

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
v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################
#####################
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


#--1、维修结构基础数据
#--2、配件指数基础数据
#--3、空投基础数据
#--4、倒挂基础数据
#--5、单店成本基础数据



query_1="
select
      'ZHLP_0600A'                                                                       AS quota_code
      ,'资源利用率-分子'                                                                 AS quota_code_name
      ,sum(t.Sum_Fee_Amt)                                                               AS statistic_num
      ,date_sub('${currenttime}',1)                                                     AS statistic_time
      ,t.comcode                                                                        AS comcode
from(
    select
          sum(a.Sum_Fee_Amt) as co_sumfee
          ,SUM(if(b.iscooperation = '1', a.Sum_Fee_Amt, 0)) AS Sum_Fee_Amt
          ,b.comcode
      from (select 
                Garg_No,comcode
                ,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) a
     inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
      on a.Garg_No = b.Garg_No
      and a.comcode = b.comcode
  group by b.comcode
 )t
group by t.comcode

union all

select
      'ZHLP_0600B'                                                                      AS quota_code
      ,'资源利用率-分母'                                                                 AS quota_code_name
      ,sum(t.co_sumfee)                                                                 AS statistic_num
      ,date_sub('${currenttime}',1)                                                     AS statistic_time
      ,t.comcode                                                                        AS comcode
from(
    select
          sum(a.Sum_Fee_Amt) as co_sumfee
          ,SUM(if(b.iscooperation = '1', a.Sum_Fee_Amt, 0)) AS Sum_Fee_Amt
          ,b.comcode
      from (select 
                Garg_No,comcode
                ,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) a
     inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
      on a.Garg_No = b.Garg_No
      and a.comcode = b.comcode
  group by b.comcode
 )t
group by t.comcode

union all

select 
        'ZHLP_0601A'                                                                        AS quota_code
        ,'4s店金额占比--分子'                                                               AS quota_code_name
        ,sum(t.Sum_Fee_Amt)                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode
  from (  select     
                sum(a.Sum_Fee_Amt)                    as co_sumfee
                ,SUM(if(b.is4s='4S',a.Sum_Fee_Amt,0)) AS Sum_Fee_Amt
                ,b.comcode
          from (select
                 Garg_No,comcode
                 ,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by Garg_No,comcode) a
    inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
            on a.Garg_No = b.Garg_No
            and a.comcode = b.comcode 
      group by b.comcode                
      ) t 
group by t.comcode 

union all 

select 
        'ZHLP_0601B'                                                                        AS quota_code
        ,'4s店金额占比--分母'                                                               AS quota_code_name
        ,sum(t.co_sumfee)                                                                  AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode
  from (  select     
                sum(a.Sum_Fee_Amt)                    as co_sumfee
                ,SUM(if(b.is4s='4S',a.Sum_Fee_Amt,0)) AS Sum_Fee_Amt
                ,b.comcode
          from (select
                 Garg_No,comcode
                 ,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by Garg_No,comcode) a
    inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
            on a.Garg_No = b.Garg_No
            and a.comcode = b.comcode 
      group by b.comcode                
      ) t 
group by t.comcode 

union all 

select 
         'ZHLP_0602A'                                                                       AS quota_code
        ,'合作修理厂覆盖率--分子'                                                            AS quota_code_name
        ,sum(t.cnt1)                                                                       AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode 
      from (  select SUM(if(b.iscooperation = '1',1,0)) as cnt1
                     ,COUNT(a.Garg_No)                  AS cnt_total
                     ,b.comcode
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a  
          inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t   
group by t.comcode 

union all

select 
         'ZHLP_0602B'                                                                       AS quota_code
        ,'合作修理厂覆盖率--分母'                                                            AS quota_code_name
        ,sum(t.cnt_total)                                                                  AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode 
      from (  select SUM(if(b.iscooperation = '1',1,0)) as cnt1
                     ,COUNT(a.Garg_No)                  AS cnt_total
                     ,b.comcode
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a  
          inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t   
group by t.comcode 

union all

select 
         'ZHLP_0603A'                                                                       AS quota_code
        ,'合作修理厂4s店占比--分子'                                                          AS quota_code_name
        ,sum(t.cnt_4s)                                                                     AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode   
      from (  select count(a.Garg_No)                                      as cnt_total
                     ,SUM(if(b.is4s = '4S' AND b.iscooperation = '1',1,0)) AS cnt_4s
                     ,b.comcode                     
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a
           inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b 
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t 
 group by t.comcode 

union all

select 
         'ZHLP_0603B'                                                                       AS quota_code
        ,'合作修理厂4s店占比--分母'                                                          AS quota_code_name
        ,sum(t.cnt_total)                                                                  AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode   
      from (  select count(a.Garg_No)                                      as cnt_total
                     ,SUM(if(b.is4s = '4S' AND b.iscooperation = '1',1,0)) AS cnt_4s
                     ,b.comcode                     
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a
           inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b 
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t 
 group by t.comcode 

union all

select 
         'ZHLP_0604A'                                                                       AS quota_code
        ,'合作修理厂综修厂占比--分子'                                                        AS quota_code_name
        ,sum(t.cnt_4s)                                                                     AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode     
      from (  select count(a.Garg_No)                                        as cnt_total
                     ,SUM(if(b.is4s = '综修' AND b.iscooperation = '1',1,0)) AS cnt_4s
                     ,b.comcode                     
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a
           inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b 
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t 
 group by t.comcode 
              
union all

select 
         'ZHLP_0604B'                                                                       AS quota_code
        ,'合作修理厂综修厂占比--分母'                                                        AS quota_code_name
        ,sum(t.cnt_total)                                                                     AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode     
      from (  select count(a.Garg_No)                                        as cnt_total
                     ,SUM(if(b.is4s = '综修' AND b.iscooperation = '1',1,0)) AS cnt_4s
                     ,b.comcode                     
                from (select Garg_No,comcode
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by Garg_No,comcode) a
           inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b 
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode                
            ) t 
 group by t.comcode 
              
union all

select 
         'ZHLP_0605A'                                                                       AS quota_code
        ,'4s店数量占比--分子'                                                                     AS quota_code_name
        ,sum(t.cnt_4s)                                                                     AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode   
         from (  select count(a.Garg_No)            as cnt_total
                        ,SUM(if(b.is4s = '4S',1,0)) AS cnt_4s
                        ,b.comcode   
                   from (select Garg_No,comcode
                           from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                          where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                          group by  Garg_No,comcode)a
             inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                     on a.Garg_No = b.Garg_No
                     and a.comcode = b.comcode
               group by b.comcode                
              ) t   
     group by t.comcode  
                 
union all

select 
         'ZHLP_0605B'                                                                       AS quota_code
        ,'4s店数量占比--分母'                                                                     AS quota_code_name
        ,sum(t.cnt_total)                                                                  AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode   
         from (  select count(a.Garg_No)            as cnt_total
                        ,SUM(if(b.is4s = '4S',1,0)) AS cnt_4s
                        ,b.comcode   
                   from (select Garg_No,comcode
                           from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                          where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                          group by  Garg_No,comcode)a
             inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                     on a.Garg_No = b.Garg_No
                     and a.comcode = b.comcode
               group by b.comcode                
              ) t   
     group by t.comcode  
                 
union all

select 
         'ZHLP_0606A'                                                                       AS quota_code
        ,'非合作4s店占比（流失率）--分子'                                                    AS quota_code_name
        , sum(t.nco_4s)                                                                    AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode    
      from (  select sum(a.Sum_Fee_Amt)                                                as cnt_total 
                     ,SUM(if(b.is4s = '4S' AND b.iscooperation = '0',a.Sum_Fee_Amt,0)) AS nco_4s
                     ,b.comcode
                from (select Garg_No,comcode,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by  Garg_No,comcode) a
               inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode
           ) t   
 group by t.comcode

 union all

select 
         'ZHLP_0606B'                                                                       AS quota_code
        ,'非合作4s店占比（流失率）--分母'                                                    AS quota_code_name
        , sum(t.cnt_total)                                                                 AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t.comcode                                                                         AS comcode    
      from (  select sum(a.Sum_Fee_Amt)                                                as cnt_total 
                     ,SUM(if(b.is4s = '4S' AND b.iscooperation = '0',a.Sum_Fee_Amt,0)) AS nco_4s
                     ,b.comcode
                from (select Garg_No,comcode,SUM(Sum_Fee_Amt) AS Sum_Fee_Amt
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
                       where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                       group by  Garg_No,comcode) a
               inner join ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO b  
                  on a.Garg_No = b.Garg_No
                  and a.comcode=b.comcode
            group by b.comcode
           ) t   
 group by t.comcode
"

query_2="--配件指数基础数据
select 
         'ZHLP_0607A'                                                                               AS quota_code
        ,'单店价格指数--分子'                                                                             AS quota_code_name
        , sum(c.Sum_Loss_Apprv_Unit_Amt)                                                           AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode  
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
     
group by a.comcode
union all    

select 
         'ZHLP_0607B'                                                                               AS quota_code
        ,'单店价格指数--分母'                                                                             AS quota_code_name
        , sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))  AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode  
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
     
group by a.comcode
union all   


select 

         'ZHLP_0608A'                                                                               AS quota_code
        ,'4s店价格指数--分子'                                                                             AS quota_code_name
        , sum(c.Sum_Loss_Apprv_Unit_Amt)                                                             AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode  
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join  (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
  where a.is4S='4S'
group by a.comcode
        
union all

select 

         'ZHLP_0608B'                                                                               AS quota_code
        ,'4s店价格指数--分母'                                                                             AS quota_code_name
        , sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))                                 AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode  
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join  (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
  where a.is4S='4S'
group by a.comcode
        
union all

select 
         'ZHLP_0609A'                                                                               AS quota_code
        ,'综修厂价格指数--分子'                                                                           AS quota_code_name
        , sum(c.Sum_Loss_Apprv_Unit_Amt)                                                           AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode 
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
   where a.is4s = '综修'
group by a.comcode

union all

select 
         'ZHLP_0609B'                                                                               AS quota_code
        ,'综修厂价格指数--分母'                                                                           AS quota_code_name
        , sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))                                  AS statistic_num
        ,date_sub('${currenttime}',1)                                                              AS statistic_time
        ,a.comcode                                                                                   AS comcode 
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
   where a.is4s = '综修'
group by a.comcode

union all



 select  
        'ZHLP_0610A'                                                                          AS quota_code
        ,'4s店合作价格指数--分子'                                                                    AS quota_code_name
        ,sum(c.Sum_Loss_Apprv_Unit_Amt)                                                         AS statistic_num
        ,date_sub('${currenttime}',1)                                                         AS statistic_time
        ,a.comcode                                                                           AS comcode 
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
   where a.is4s = '4S'
     and a.iscooperation = '1'
group by a.comcode

union all


 select  
        'ZHLP_0610B'                                                                          AS quota_code
        ,'4s店合作价格指数-分母'                                                                    AS quota_code_name
        , sum(c.Safe_4s_Amt /(1/c.Chg_Part_Quantity) )     AS statistic_num
        ,date_sub('${currenttime}',1)                                                         AS statistic_time
        ,a.comcode                                                                           AS comcode 
    from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
   inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
      on a.Garg_No = c.Garg_No
   where a.is4s = '4S'
     and a.iscooperation = '1'
group by a.comcode

union all

 select  
            'ZHLP_0611A'                                                                          AS quota_code
            ,'4s店非合作价格指数--分子'                                                                   AS quota_code_name
            ,sum(c.Sum_Loss_Apprv_Unit_Amt)                                                      AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                           AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
      where  a.is4s = '4S'
         and a.iscooperation = '0'
    group by a.comcode

union all

 select  
            'ZHLP_0611B'                                                                          AS quota_code
            ,'4s店非合作价格指数--分母'                                                                   AS quota_code_name
            ,sum(c.Safe_4s_Amt /(1/c.Chg_Part_Quantity) )                                         AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                           AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No,comcode) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
      where  a.is4s = '4S'
         and a.iscooperation = '0'
    group by a.comcode

union all


select  
            'ZHLP_0612A'                                                                           AS quota_code
            ,'合作修理厂价格指数--分子'                                                                  AS quota_code_name
            ,sum(c.Sum_Loss_Apprv_Unit_Amt)                                                        AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                            AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
       where a.is4s = '综修'
         and a.iscooperation = '1'   
    group by a.comcode

union all

select  
            'ZHLP_0612B'                                                                           AS quota_code
            ,'合作修理厂价格指数--分母'                                                                  AS quota_code_name
            , sum(c.Safe_4s_Amt /(1/c.Chg_Part_Quantity) )                                       AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                            AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
       where a.is4s = '综修'
         and a.iscooperation = '1'   
    group by a.comcode

union all

select  
            'ZHLP_0613A'                                                                          AS quota_code
            ,'非合作修理厂价格指数--分子'                                                                  AS quota_code_name
            ,sum(c.Sum_Loss_Apprv_Unit_Amt)                                                         AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                           AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
       where a.is4s = '综修'
         and a.iscooperation = '0'
    group by a.comcode

union all

select  
            'ZHLP_0613B'                                                                          AS quota_code
            ,'非合作修理厂价格指数--分母'                                                                  AS quota_code_name
            , sum(c.Safe_4s_Amt /(1/c.Chg_Part_Quantity) )     AS statistic_num
            ,date_sub('${currenttime}',1)                                                         AS statistic_time
            ,a.comcode                                                                           AS comcode 
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO 
            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            group by  Garg_No) b
      on a.Garg_No = b.Garg_No
    left join (select Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity
            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
            and Sum_Loss_Apprv_Unit_Amt >0
            group by  Garg_No,Sum_Loss_Apprv_Unit_Amt,Safe_4s_Amt,Chg_Part_Quantity) c
          on a.Garg_No = c.Garg_No
       where a.is4s = '综修'
         and a.iscooperation = '0'
    group by a.comcode

"
query_3="
select 
         'ZHLP_0614A'                                                                         AS quota_code
        ,'空投修理厂占比--分子'                                                                     AS quota_code_name
        , COALESCE(a.fac_kt_cnt,0)                                                           AS statistic_num
        ,date_sub('${currenttime}',1)                                                        AS statistic_time
        ,a.comcode                                                                           AS comcode
     from (select 
            count(a.Garg_No)                              as fac_total_cnt
            ,SUM(if(a.SUMLOSSAPPROVAL > 0 and a.premium <= 0,1,0)) as fac_kt_cnt
            ,a.comcode
             from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
             inner join (select Garg_No,comcode
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No,comcode) b 
                  on a.Garg_No = b.Garg_No
                 and a.comcode = b.comcode
            group by a.comcode
           ) a
              
union all

select 
         'ZHLP_0614B'                                                                         AS quota_code
        ,'空投修理厂占比--分母'                                                                     AS quota_code_name
        , COALESCE(a.fac_total_cnt,0)                                         AS statistic_num
        ,date_sub('${currenttime}',1)                                                        AS statistic_time
        ,a.comcode                                                                           AS comcode
     from (select 
            count(a.Garg_No)                              as fac_total_cnt
            ,SUM(if(a.SUMLOSSAPPROVAL > 0 and a.premium <= 0,1,0)) as fac_kt_cnt
            ,a.comcode
             from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
             inner join (select Garg_No,comcode
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No,comcode) b 
                  on a.Garg_No = b.Garg_No
                 and a.comcode = b.comcode
            group by a.comcode
           ) a
              
union all

select 
         'ZHLP_0615'                                                                       AS quota_code
        ,'空投修理厂数量'                                                                   AS quota_code_name
        , count(distinct a.Garg_No)                                                        AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,a.comcode                                                                           AS comcode          
  from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join (select Garg_No
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b 
        on a.Garg_No = b.Garg_No
   and a.SUMLOSSAPPROVAL > 0 and a.premium <= 0
 group by a.comcode

union all

select 
         'ZHLP_0616'                                                                       AS quota_code
        ,'空投金额'                                                                         AS quota_code_name
        , sum(a.SUMLOSSAPPROVAL)                                                             AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,a.comcode                                                                           AS comcode  
  from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join (select Garg_No,SUM(Sum_Fee_Amt) as Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b  
                  on a.Garg_No = b.Garg_No
   and a.SUMLOSSAPPROVAL > 0 and a.premium <= 0
 group by a.comcode

union all

--1、修理厂占比
select 
         'ZHLP_0617A'                                                                       AS quota_code
        ,'倒挂修理厂占比--分子'                                                                    AS quota_code_name
        , COALESCE(a.fac_kt_cnt,0)                                                          AS statistic_num
        ,date_sub('${currenttime}',1)                                                       AS statistic_time
        ,a.comcode                                                                          AS comcode
  from ( select count(a.Garg_No)                    as fac_total_cnt
                   ,SUM(if(a.WeiBao_Rate > 90,1,0)) as fac_kt_cnt
                   ,a.comcode  
              from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
              inner join (select Garg_No
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b 
                  on a.Garg_No = b.Garg_No
          group by a.comcode
          ) a 

union all

select 
         'ZHLP_0617B'                                                                       AS quota_code
        ,'倒挂修理厂占比--分母'                                                                    AS quota_code_name
        , COALESCE(a.fac_total_cnt,0)                                                       AS statistic_num
        ,date_sub('${currenttime}',1)                                                       AS statistic_time
        ,a.comcode                                                                          AS comcode
  from ( select count(a.Garg_No)                    as fac_total_cnt
                   ,SUM(if(a.WeiBao_Rate > 90,1,0)) as fac_kt_cnt
                   ,a.comcode  
              from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
              inner join (select Garg_No
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b 
                  on a.Garg_No = b.Garg_No
          group by a.comcode
          ) a 

union all

select 
         'ZHLP_0618'                                                                       AS quota_code
        ,'倒挂修理厂数量'                                                                   AS quota_code_name
        , count(distinct a.Garg_No)                                                                         AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,a.comcode                                                                           AS comcode 
  from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join (select Garg_No
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b  
                  on a.Garg_No = b.Garg_No
   and a.WeiBao_Rate > 90
 group by a.comcode
       
union all 

select 
         'ZHLP_0619'                                                                       AS quota_code
        ,'多投金额'                                                                         AS quota_code_name
        , 0                                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,a.comcode                                                                         AS comcode 
  from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
  inner join (select Garg_No,SUM(Sum_Fee_Amt) as Sum_Fee_Amt
            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
            where to_date(Verip_Final_Dttm) between '${special_beg_date}' and date_sub('${special_end_date}',1) 
            group by  Garg_No) b  
                  on a.Garg_No = b.Garg_No
  and a.WeiBao_Rate > 90 
group by a.comcode  

"

query_4="
select
         'ZHLP_0620A'                                                                        AS quota_code
        ,'双超率--分子'                                                                            AS quota_code_name
        , SUM(t.double_over_sign)                                                            AS statistic_num
        ,date_sub('${currenttime}',1)                                                       AS statistic_time
        ,t.comcode                                                                          AS comcode 
from(
        select
        t1.plant_index                                                                                                                 AS plant_index 
        ,t1.is4s                                                                                                                       AS is4s
        ,t2.4S_index                                                                                                                   AS 4S_index    
        ,t3.part_index                                                                                                                 AS part_index 
        ,t1.comcode                                                                                                                    AS comcode
        ,case when t1.is4s='4S' and t1.plant_index >t2.4S_index then 1
              when t1.is4s='综修' and t1.plant_index >t3.part_index then 1 
              else 0 end                                                                                                               AS part_over_sign  
        ,case when t1.work_time_rate > 1 then 1 else 0 end                                                                             AS time_over_sign   
        ,case when t1.is4s='4S' and t1.plant_index >t2.4S_index and ( t1.work_time_rate > 1) then 1
              when t1.is4s='综修' and t1.plant_index >t3.part_index and ( t1.work_time_rate > 1) then 1 
              else 0 end                                                                                                                AS double_over_sign 
        from (select 
                 sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))                               AS plant_index
                ,SUM(b.Discount_Loss_Amt) /SUM(b.Discount_Refer_Amt)                                                                    AS work_time_rate
                ,a.comcode
                ,a.is4s
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join  (select Garg_No,SUM(Discount_Loss_Amt) AS Discount_Loss_Amt,SUM(Discount_Refer_Amt) AS Discount_Refer_Amt
                            from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            group by Garg_No) b
                  on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No
                group by a.comcode,a.is4s
                )t1
        left join (
                select
                        substr(a.comcode,1,4)          AS comcode
                        ,sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))       AS 4S_index
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            group by  Garg_No) b
                  on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No 
                where a.is4s = '4S'
                group by substr(a.comcode,1,4)
                )t2
                on substr(t1.comcode,1,4) = t2.comcode
        left join(
                select
                a.comcode                      AS comcode
                ,sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))               AS part_index
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                             where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                             group by  Garg_No) b
                    on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No
                where a.is4s = '综修'
                group by a.comcode
                )t3
                on t1.comcode = t3.comcode
) t
group by t.comcode

union all

select
         'ZHLP_0620B'                                                                       AS quota_code
        ,'双超率--分母'                                                                     AS quota_code_name
        , COUNT(t1.comcode)                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t1.comcode                                                                        AS comcode
 from(
        select
        a.comcode
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
        inner join  (select 
                        Garg_No
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                        where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                        group by Garg_No) b
            on a.Garg_No = b.Garg_No
        ) t1
 group by t1.comcode 

union all

select
         'ZHLP_0621A'                                                                       AS quota_code
        ,'工时折率超标率--分子'                                                                   AS quota_code_name
        , SUM(t1.over_sign)                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t1.comcode                                                                        AS comcode
 from(
        select
        b.Discount_Loss_Amt /b.Discount_Refer_Amt                                             AS work_time_rate
        ,case when b.Discount_Loss_Amt /b.Discount_Refer_Amt >1 then 1 else 0 end           AS over_sign
        ,a.comcode
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
        inner join  (select 
                        Garg_No
                        ,SUM(Discount_Loss_Amt)  AS Discount_Loss_Amt        
                        ,SUM(Discount_Refer_Amt) AS Discount_Refer_Amt
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                        where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                        group by Garg_No) b
            on a.Garg_No = b.Garg_No
        ) t1
 group by t1.comcode 

union all

select
         'ZHLP_0621B'                                                                       AS quota_code
        ,'工时折率超标率--分母'                                                              AS quota_code_name
        , COUNT(t1.comcode)                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t1.comcode                                                                        AS comcode
 from(
        select
        b.Discount_Loss_Amt /b.Discount_Refer_Amt                                             AS work_time_rate
        ,case when b.Discount_Loss_Amt /b.Discount_Refer_Amt >1 then 1 else 0 end           AS over_sign
        ,a.comcode
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
        inner join  (select 
                        Garg_No
                        ,SUM(Discount_Loss_Amt)  AS Discount_Loss_Amt        
                        ,SUM(Discount_Refer_Amt) AS Discount_Refer_Amt
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                        where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                        group by Garg_No) b
            on a.Garg_No = b.Garg_No
        ) t1
 group by t1.comcode 

union all

select
         'ZHLP_0622A'                                                                              AS quota_code
        ,'配件指数超标率--分子'                                                                          AS quota_code_name
        , SUM(t.part_over_sign)                                                                   AS statistic_num
        ,date_sub('${currenttime}',1)                                                             AS statistic_time
        ,t.comcode                                                                               AS comcode 
from(
        select
        t1.plant_index                                                                                                            AS plant_index 
        ,t2.4S_index                                                                                                              AS 4S_index  
        ,t3.part_index                                                                                                            AS part_index  
        ,t1.comcode                                                                                                               AS comcode
        ,case when t1.is4s='4S' and t1.plant_index >t2.4S_index then 1
              when t1.is4s='综修' and t1.plant_index >t3.part_index then 1 
              else 0 end                                                                                                          AS part_over_sign  
        from (select 
                 sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))                               AS plant_index
                ,a.comcode
                ,a.is4s
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            group by Garg_No) b
                  on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No
                group by a.comcode,a.is4s
                )t1
        left join (
                select
                        substr(a.comcode,1,4)          AS comcode
                        ,sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))       AS 4S_index
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                            where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            group by  Garg_No) b
                  on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No 
                where a.is4s = '4S'
                group by substr(a.comcode,1,4)
                )t2
                on substr(t1.comcode,1,4) = t2.comcode
        left join(
                select
                a.comcode                      AS comcode
                ,sum(c.Sum_Loss_Apprv_Unit_Amt) / sum(COALESCE(c.Safe_4s_Amt,0) /(1/c.Chg_Part_Quantity))               AS part_index
                from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
                inner join  (select Garg_No from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO  
                             where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                             group by  Garg_No) b
                    on a.Garg_No = b.Garg_No
                left join  (select Garg_No
                                  ,SUM(Sum_Loss_Apprv_Unit_Amt)         AS Sum_Loss_Apprv_Unit_Amt
                                  ,SUM(Safe_4s_Amt)                     AS Safe_4s_Amt
                                  ,SUM(Chg_Part_Quantity)               AS Chg_Part_Quantity
                            from ${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX   
                            where to_date(Verify_End_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                            and COALESCE(Safe_4s_Amt,0) /(1/Chg_Part_Quantity) > 0 
                            and Sum_Loss_Apprv_Unit_Amt >0
                            group by  Garg_No) c
                  on a.Garg_No = c.Garg_No
                where a.is4s = '综修'
                group by a.comcode
                )t3
                on t1.comcode = t3.comcode
) t
group by t.comcode


union all

select
         'ZHLP_0622B'                                                                       AS quota_code
        ,'配件指数超标率--分母'                                                              AS quota_code_name
        , COUNT(t1.comcode)                                                                AS statistic_num
        ,date_sub('${currenttime}',1)                                                      AS statistic_time
        ,t1.comcode                                                                        AS comcode
 from(
        select
        a.comcode
        from ${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO a
        inner join  (select 
                        Garg_No
                        from ${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO   
                        where to_date(Verip_Final_Dttm) between '${v_year_first}' and date_sub('${currenttime}',1) 
                        group by Garg_No) b
            on a.Garg_No = b.Garg_No
        ) t1
 group by t1.comcode 
"

# 指标数据插入分区临时表
query_5="
select t1.quota_code                 as quota_code,
       t1.quota_code_name            as quota_code_name,
       to_date(t1.statistic_time)    as statistic_time, 
       t1.statistic_num              as statistic_num,
       t1.comcode                    as comcode,
       t2.levl_1_cmpn_no             as comcode1,
       t2.levl_2_cmpn_no             as comcode2,
       t2.levl_3_cmpn_no             as comcode3,
       t2.levl_4_cmpn_no             as comcode4,
       t2.levl_5_cmpn_no             as comcode5,
       t2.levl_6_cmpn_no             as comcode6,
       t3.province_code              as province_code,     --行政区_省代码
       t3.city_code                  as city_code,          --行政区_市代码
       t3.county_code                as county_code,             --行政区_区代码
       date_format('${currenttime}', 'yyyy-MM-dd HH:mm:ss') as crt_time,
       'I'                           as etl_stat_cd,
       ''                            as etl_sys_cd,
       'claim_quota_business_04.sh'  as etl_job,
       ''                            as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.tmp_claim_quota_business_04_01 t1
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no
"

#指标数据插入投递表
query_6="
alter table ${owner_2}.tmp_claim_quota_business_04_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_claim_quota_business_04_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_claim_quota_business_04_send partition(part_zone = '${part_zone}')
select t1.Quota_Cd,    
       t1.Quota_Cd_Nm, 
       t1.Stat_Dt,     
       t1.Stat_Num_Amt,
       t1.Org_Cd,      
       t1.Org_No_1,    
       t1.Org_No_2,    
       t1.Org_No_3,    
       t1.Org_No_4,    
       t1.Org_No_5,    
       t1.Org_No_6,    
       t1.Prvc_Cd,               --行政区_省代码
       t1.City_Cd,               --行政区_市代码
       t1.Coty_Cd,                --行政区_区代码
       t1.Crt_Dttm,    
      'D' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       t1.rowlock
from ${owner_2}.claim_quota_business_04 t1 
left join ${owner_2}.tmp_claim_quota_business_04_part t2 
  on t1.Quota_Cd = t2.quota_code 
  and t1.Stat_Dt = t2.statistic_time 
  and t1.Org_Cd = t2.comcode 
  and t1.Coty_Cd = t2.county_code 
where t1.part_zone = '${part_zone}' and t2.quota_code is null
union all 
select t1.quota_code          as Quota_Cd,
       t1.quota_code_name     as Quota_Cd_Nm ,
       t1.statistic_time      as Stat_Dt ,
       t1.statistic_num       as Stat_Num_Amt,
       t1.comcode             as Org_Cd,
       t1.comcode1            as Org_No_1,
       t1.comcode2            as Org_No_2,
       t1.comcode3            as Org_No_3,
       t1.comcode4            as Org_No_4,
       t1.comcode5            as Org_No_5,
       t1.comcode6            as Org_No_6,
       t1.province_code       as Prvc_Cd,            --行政区_省代码
       t1.city_code           as City_Cd,                --行政区_市代码
       t1.county_code         as Coty_Cd,             --行政区_区代码
       t1.crt_time            as Crt_Dttm,
       'I'                    as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.tmp_claim_quota_business_04_part t1 
"


#  指标数据插入分区表
query_7="
alter table ${owner_2}.claim_quota_business_04 add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.claim_quota_business_04 partition(part_zone='${part_zone}')
select quota_code         as Quota_Cd        
       ,quota_code_name   as Quota_Cd_Nm     
       ,statistic_time    as Stat_Dt         
       ,statistic_num     as Stat_Num_Amt    
       ,comcode           as Org_Cd          
       ,comcode1          as Org_No_1     
       ,comcode2          as Org_No_2     
       ,comcode3          as Org_No_3     
       ,comcode4          as Org_No_4     
       ,comcode5          as Org_No_5     
       ,comcode6          as Org_No_6     
       ,province_code     as Prvc_Cd                   --行政区_省代码
       ,city_code         as City_Cd                   --行政区_市代码
       ,county_code       as Coty_Cd                   --行政区_区代码
       ,crt_time          as Crt_Dttm     
       ,etl_stat_cd       as Etl_Stat_Cd  
       ,etl_sys_cd        as Etl_Sys_Cd   
       ,etl_job           as Etl_Job      
       ,etl_src           as Etl_Src      
       ,etl_inst_dttm     as Etl_Inst_Dttm
       ,etl_upd_dttm      as Etl_Upd_Dttm 
       ,rowlock            
from ${owner_2}.tmp_claim_quota_business_04_part   
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"


Shlog "INFO" "query_1 指标-外修厂维修结构汇总指标插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2 指标-外修厂配件指数汇总指标插入临时表"   ${logfile}
Insert_Append "${query_2}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3 指标-外修厂空投、到挂汇总指标插入临时表"   ${logfile}
Insert_Append "${query_3}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4 指标-外修厂单店成本汇总指标插入临时表"   ${logfile}
Insert_Append "${query_4}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_5}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${tmp_table_send}"  "${source_para}"

Shlog "INFO" "query_4-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${table}"  "${source_para}"

#发送数据到kafka#加载认证配置
 KINIT_PARAM_S=$KINIT_PARAM
 Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_04" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_BUSINESS_04.sh"   ${logfile}
Shlog "INFO" "外修厂指标"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

