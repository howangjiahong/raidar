#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_03.sh
#脚本功能:      1、车险结案监控(承保机构,人伤,服务)
#                  -伤者人均基础数据
#                  -残亡人均基础数据
#                  -非残亡人均基础数据
#                  -伤残率基础数据
#                  -核减率
#                  -三期人均     
#编写人  :      panwei
#编写日期:      2021-01-22 初次编写的日期           
#修改记录:      sh CLAIM_QUOTA_BUSINESS_03.sh -s 2021-02-07 -e 2021-02-08             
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
tmp_table_zyy="${owner_2}.tmp_claim_quota_business_03_01"
tmp_table_part="${owner_2}.tmp_claim_quota_business_03_part"
tmp_table_send="${owner_2}.tmp_claim_quota_business_03_send"

table="${owner_2}.claim_quota_business_03"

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


# 伤者人均基础数据
# 残亡人均基础数据
# 非残亡人均基础数据
# 伤残率基础数据
# 核减率
# 三期人均     




# MIS 系统人伤
query_1="
-- 1、人伤已决赔款当年
select  'M2024' as quota_code                                         --指标代码
        ,''     as quota_code_name                                    --指标名称
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y)     as statistic_num                --统计值 人伤已决赔款当年
        ,t1.comcode        as comcode                                --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y --人伤已决赔款当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
         ) t1
group by t1.comcode

union  all

-- 2、人伤已决赔款当年_去年同期 
select  'M2024' as quota_code                                         --指标代码
        ,''     as quota_code_name                                    --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y_LASTY)     as statistic_num                          --人伤已决赔款当年_去年同期  
        ,t1.comcode        as comcode                                --所属机构代码        
 from   (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y_LASTY --人伤已决赔款当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
         ) t1
group by t1.comcode

union all 

-- 3、人伤已决伤者数当年(人伤)
select  'M2082'  as quota_code                                         --指标代码
         ,''     as quota_code_name                                    --指标名称 
         ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
         ,sum(t1.PERSONCNT_END_INJURY_Y)     as statistic_num                          --人伤已决伤者数当年    
         ,t1.comcode        as comcode                                --所属机构代码                                 
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y --人伤已决伤者数当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
         ) t1
group by t1.comcode  

union all

-- 4、人伤已决伤者数当年_去年同期(人伤)
select  'M2082'  as quota_code                                         --指标代码
         ,''     as quota_code_name                                    --指标名称 
         ,add_months(date_sub('${currenttime}',1),-12) as statistic_time  --统计时间 20210121
         ,sum(t1.PERSONCNT_END_INJURY_Y_LASTY)      as statistic_num                         --人伤已决伤者数当年_去年同期
         ,t1.comcode         as comcode                               --所属机构代码         
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y_LASTY --人伤已决伤者数当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
         ) t1
group by t1.comcode     

union all

-- 残亡人均基础数据
-- 1、人伤已决赔款当年(残亡)
select  'ZHLP_0301' as quota_code                                     --指标代码
        ,''         as quota_code_name                                --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y)      as statistic_num                         --人伤已决赔款当年
        ,t1.comcode         as comcode                               --所属机构代码      
  from  (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y --人伤已决赔款当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type in ('死亡','伤残')
         )  t1
group by  t1.comcode
              
union all

-- 2、人伤已决赔款当年_去年同期(残亡)
select  'ZHLP_0301'  as quota_code                                   --指标代码
        ,''          as quota_code_name                              --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time              --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y_LASTY)     as statistic_num                         --人伤已决赔款当年_去年同期
        ,t1.comcode        as comcode                               --所属机构代码              
  from  (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y_LASTY --人伤已决赔款当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type in ('死亡','伤残')
        )  t1
group by  t1.comcode
                 
union all

-- 3、人伤已决伤者数当年(残亡)
select  'ZHLP_0302'  as quota_code                                   --指标代码
        ,''          as quota_code_name                              --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time              --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y)     as statistic_num                         --人伤已决伤者数当年 
        ,t1.comcode        as comcode                               --所属机构代码

  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y --人伤已决伤者数当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type in ('死亡','伤残')
          )  t1
group by  t1.comcode         

union all 

--4、人伤已决伤者数当年_去年同期(残亡)
select  'ZHLP_0302'    as quota_code                                  --指标代码
        ,''            as quota_code_name                             --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y_LASTY)     as statistic_num                          --人伤已决伤者数当年_去年同期
        ,t1.comcode        as comcode                                --所属机构代码      
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y_LASTY --人伤已决伤者数当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type in ('死亡','伤残')
        )  t1
group by  t1.comcode

union all             
--非残亡人均基础数据
-- 1、人伤已决赔款当年(非残亡)
select  'ZHLP_0305'        as quota_code                              --指标代码
        ,''                as quota_code_name                         --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y)     as statistic_num                          --人伤已决赔款当年    
        ,t1.comcode        as comcode                                --所属机构代码 
  from  (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y --人伤已决赔款当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
            and  a.injury_type not in ('死亡','伤残','无')  -- 2021-03-15 非残亡增加'无'过滤条件
        ) t1
group by t1.comcode
        
union all

-- 2、人伤已决赔款当年_去年同期(非残亡)
select  'ZHLP_0305' as quota_code                                     --指标代码
        ,''         as quota_code_name                                --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.SUMPAID_INJURY_Y_LASTY)     as statistic_num                          --人伤已决赔款当年_去年同期
        ,t1.comcode        as comcode                                --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.SUMPAID_INJURY_Y_LASTY --人伤已决赔款当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
            and  a.injury_type not in ('死亡','伤残','无')  -- 2021-03-15 非残亡增加'无'过滤条件
        ) t1
group by t1.comcode

union all

--3、人伤已决伤者数当年(非残亡)
select  'ZHLP_0306'  as quota_code                                    --指标代码
        ,''          as quota_code_name                               --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y)     as statistic_num                          --人伤已决伤者数当年
        ,t1.comcode        as comcode                                --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y --人伤已决伤者数当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
            and  a.injury_type not in ('死亡','伤残','无')  -- 2021-03-15 非残亡增加'无'过滤条件
        ) t1
group by t1.comcode

union all

--4、人伤已决伤者数当年_去年同期(非残亡)
select  'ZHLP_0306'     as quota_code                                 --指标代码
        ,''             as quota_code_name                            --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y_LASTY)     as statistic_num                          --人伤已决伤者数当年_去年同期
        ,t1.comcode        as comcode                                --所属机构代码       
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y_LASTY --人伤已决伤者数当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
            and  a.injury_type not in ('死亡','伤残','无')  -- 2021-03-15 非残亡增加'无'过滤条件
        ) t1
group by t1.comcode

union all

-- 伤残率基础数据
-- 1、人伤已决涉残伤者数当年
select  'ZHLP_0309' as quota_code                                         --指标代码
        ,''         as quota_code_name                                    --指标名称
        ,date_sub('${currenttime}',1) as statistic_time                   --统计时间 20210121 
        ,sum(t1.PERSONCNT_END_INJURY_Y)     as statistic_num                              --人伤已决涉残伤者数当年
        ,t1.comcode        as comcode                                    --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y --人伤已决涉残伤者数当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type ='伤残'
       ) t1
group by t1.comcode
              
union all

-- 2、人伤已决涉残伤者数当年_去年同期
select  'ZHLP_0309' as quota_code                                     --指标代码
        ,''         as quota_code_name                                --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y_LASTY)     as statistic_num                          --人伤已决涉残伤者数当年_去年同期
        ,t1.comcode        as comcode                                --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y_LASTY --人伤已决涉残伤者数当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
          and  a.injury_type ='伤残'
       ) t1
group by t1.comcode

union all

--3、人伤已决伤者数当年(服务)
select  'ZHLP_0310'      as quota_code                                --指标代码
        ,''              as quota_code_name                           --指标名称
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121 
        ,sum(t1.PERSONCNT_END_INJURY_Y)     as statistic_num                          --人伤已决伤者数当年
        ,t1.comcode        as comcode                                --所属机构代码        
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y --人伤已决伤者数当年                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
       ) t1
group by t1.comcode

union all

-- 4、人伤已决伤者数当年_去年同期(服务)
select  'ZHLP_0310' as quota_code                                     --指标代码
        ,''         as quota_code_name                                --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time               --统计时间 20210121
        ,sum(t1.PERSONCNT_END_INJURY_Y_LASTY)     as statistic_num                          --人伤已决伤者数当年_去年同期
        ,t1.comcode        as comcode                                --所属机构代码
  from  (
         select  a.comcode --分公司代码                 
                 ,a.PERSONCNT_END_INJURY_Y_LASTY --人伤已决伤者数当年_去年同期                  
           from  ccic_edw.da_l_main_car a
          where to_date(a.reportdate) = date_sub('${currenttime}',1) 
       ) t1
group by t1.comcode

union all

--核减率
--1、核损核减金额当年
select  'ZHLP_0280'     as quota_code                                 --指标代码
        ,''             as quota_code_name                            --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.verifylossreduce_y) as statistic_num                  --核损核减金额
        ,t1.comcode4                as comcode                        --所属机构代码               
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  to_date(t1.reportdate) = date_sub('${currenttime}',1)
   and  t1.islessthanzero = '否'
group by t1.comcode4
       
union all 

--2、核损核减金额当年_去年同期 
select  'ZHLP_0280'     as quota_code                                              --指标代码
        ,''             as quota_code_name                                         --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time            --统计时间 20210121
        ,sum(t1.verifylossreduce_y) as statistic_num                               --核损核减金额
        ,t1.comcode4                as comcode                                     --所属机构代码  
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  to_date(t1.reportdate) = last_day(add_months(date_sub('${currenttime}',1),-12))   
   and  t1.islessthanzero = '否'
group by t1.comcode4

union all 

--3、初次定损金额当年
select  'ZHLP_0281' as quota_code                                                  --指标代码
        ,''         as quota_code_name                                             --指标名称  
        ,date_sub('${currenttime}',1) as statistic_time                            --统计时间 20210121       
        ,sum(t1.firstdefloss_y)     as statistic_num                               --初次定损金额                 
        ,t1.comcode4                as comcode                                     --所属机构代码                     
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  to_date(t1.reportdate) = date_sub('${currenttime}',1)
   and  t1.islessthanzero = '否'
group by t1.comcode4

union all

--4、初次定损金额当年_去年同期
select  'ZHLP_0281' as quota_code                                                  --指标代码
        ,''        as quota_code_name                                              --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time  --统计时间 20210121
        ,sum(t1.firstdefloss_y)     as statistic_num                               --初次定损金额
        ,t1.comcode4                as comcode                                     --所属机构代码                 
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  to_date(t1.reportdate) = last_day(add_months(date_sub('${currenttime}',1),-12)) 
   and  t1.islessthanzero = '否'
group by t1.comcode4

union all

--三期人均
-- 1、 医药费当年 
select  'ZHLP_0284'  as quota_code                                    --指标代码
        ,''          as quota_code_name                               --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,sum(t1.sumverifyloss_medica_y) as statistic_num              --医药费 
        ,t1.comcode4                    as comcode                    --所属机构代码           
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = date_sub('${currenttime}',1)
group by t1.comcode4

union all

-- 2、医药费当年_去年同期
select  'ZHLP_0284'  as quota_code                                                     --指标代码
        ,''         as quota_code_name                                                 --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time                --统计时间 20210121
        ,sum(t1.sumverifyloss_medica_y) as statistic_num                               --医药费  
        ,t1.comcode4                    as comcode                                     --所属机构代码                      
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = last_day(add_months(date_sub('${currenttime}',1),-12))   -- 去年同期
 group by t1.comcode4

  union all
  
-- 3、营养费当年
select  'ZHLP_0287'  as quota_code                                   --指标代码
        ,''          as quota_code_name                              --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time              --统计时间 20210121
        ,sum(t1.sumverifyloss_nutrition_y)  as statistic_num         --营养费      
        ,t1.comcode4                        as comcode               --所属机构代码
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = date_sub('${currenttime}',1)
 group by t1.comcode4
       
union all

-- 4、营养费当年_去年同期
select  'ZHLP_0287'  as quota_code                                                         --指标代码
        ,''          as quota_code_name                                                    --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time                    --统计时间 20210121
        ,sum(t1.sumverifyloss_nutrition_y)  as statistic_num                               --营养费   
        ,t1.comcode4                        as comcode                                     --所属机构代码                     
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = last_day(add_months(date_sub('${currenttime}',1),-12))   -- 去年同期
 group by t1.comcode4

  union all
  
--5、误工费当年
select  'ZHLP_0290'  as quota_code                                                        --指标代码
        ,''  as quota_code_name                                                           --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time                                   --统计时间 20210121
        ,sum(t1.sumverifyloss_tardyjob_y)  as statistic_num                               --误工费
        ,t1.comcode4                       as comcode                                     --所属机构代码         
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = date_sub('${currenttime}',1)
 group by t1.comcode4

union all

  -- 6、误工费当年_去年同期
select 'ZHLP_0290'  as quota_code                                                         --指标代码
        ,''         as quota_code_name                                                    --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time                   --统计时间 20210121
        ,sum(t1.sumverifyloss_tardyjob_y)  as statistic_num                               --误工费
        ,t1.comcode4                       as comcode                                     --所属机构代码                                   
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = last_day(add_months(date_sub('${currenttime}',1),-12))   -- 去年同期
 group by t1.comcode4

union all

-- 7、护理费当年
select  'ZHLP_0293'  as quota_code                                                       --指标代码
        ,''          as quota_code_name                                                  --指标名称
        ,date_sub('${currenttime}',1) as statistic_time                                  --统计时间 20210121 
        ,sum(t1.sumverifyloss_nursing_y)  as statistic_num                               --护理费
        ,t1.comcode4                      as comcode                                     --所属机构代码                
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = date_sub('${currenttime}',1)
 group by t1.comcode4

union all

--8、护理费当年_去年同期
select  'ZHLP_0293'  as quota_code                                                       --指标代码
        ,''     as quota_code_name                                                       --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time                  --统计时间 20210121
        ,sum(t1.sumverifyloss_nursing_y)  as statistic_num                               --护理费 
        ,t1.comcode4                      as comcode                                     --所属机构代码        
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = last_day(add_months(date_sub('${currenttime}',1),-12))  -- 去年同期
group by t1.comcode4

union all

  -- 9、核损通过人数当年
select  'ZHLP_0294'  as quota_code                                                        --指标代码
        ,''          as quota_code_name                                                   --指标名称 
        ,date_sub('${currenttime}',1) as statistic_time                                   --统计时间 20210121
        ,sum(t1.personcnt_verifyloss_y)    as  statistic_num                              --核损通过人数
        ,t1.comcode4                       as comcode                                     --所属机构代码                  
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = date_sub('${currenttime}',1)
 group by t1.comcode4

union all

--10、核损通过人数当年_去年同期
select  'ZHLP_0294'  as quota_code                                                        --指标代码
        ,''          as quota_code_name                                                   --指标名称 
        ,add_months(date_sub('${currenttime}',1),-12) as statistic_time                   --统计时间 20210121
        ,sum(t1.personcnt_verifyloss_y)    as statistic_num                               --核损通过人数
        ,t1.comcode4                       as comcode                                     --所属机构代码
  from  ccic_edw.da_l_car_verifyloss_injury t1
 where  t1.reportdate = last_day(add_months(date_sub('${currenttime}',1),-12))  -- 去年同期
 group by t1.comcode4 
"

# 指标数据插入分区临时表
query_2="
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
       'CLAIM_QUOTA_BUSINESS_03.sh'  as etl_job,
       ''                            as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${owner_2}.tmp_claim_quota_business_03_01 t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
  
"

#指标数据插入投递表
query_3="
alter table ${owner_2}.tmp_claim_quota_business_03_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_claim_quota_business_03_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_claim_quota_business_03_send partition(part_zone = '${part_zone}')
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
      'D'as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       t1.rowlock
from ${owner_2}.claim_quota_business_03 t1 
left join ${owner_2}.tmp_claim_quota_business_03_part t2 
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
from ${owner_2}.tmp_claim_quota_business_03_part t1 
"


#  指标数据插入分区表
query_4="
alter table ${owner_2}.claim_quota_business_03 add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.claim_quota_business_03 partition(part_zone='${part_zone}')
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
from ${owner_2}.tmp_claim_quota_business_03_part   
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数


Shlog "INFO" "query_1-指标-M2024，M2082 伤者人均基础数据 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0305，ZHLP_0302 残亡人均基础数据 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0305，ZHLP_0306 非残亡人均基础数据 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0309，ZHLP_0310 伤残率基础数据 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0280，ZHLP_0281,ZHLP_0284,ZHLP_0287,ZHLP_0290,ZHLP_0293,ZHLP_0294核减率基础数据 数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"


Shlog "INFO" "query_2-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_4-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
 KINIT_PARAM_S=$KINIT_PARAM
 Shlog "INFO" "发送数据到kafka"   ${logfile}
 Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_03" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_BUSINESS_03.sh"   ${logfile}
Shlog "INFO" "MIS系统人伤指标"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################