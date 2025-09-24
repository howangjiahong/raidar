
#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_02.sh
#脚本功能:      1、车物-查勘-风险审核-分先发起-发起率
#                           -风险落实-命中率
#                           -风险滞留-调查滞留率
#               2、配件商相关
#编写人  :      panwei
#编写日期:      2021-01-22 初次编写的日期           
#修改记录:      sh CLAIM_QUOTA_BUSINESS_02.sh -s 2021-02-07 -e 2021-02-08             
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
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1="ch_zzt_zhlp_dev" ##脚本所落地库定义
owner_2="ch_zyy_zhlp_dev" ##脚本所落地库定义
#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_zyy="${owner_2}.tmp_claim_quota_business_02_01"
tmp_table_base_info="${owner_1}.claim_regist_base_info"
tmp_table_part="${owner_2}.tmp_claim_quota_business_02_part"
tmp_table_send="${owner_2}.tmp_claim_quota_business_02_send"

table="${owner_2}.claim_quota_business_02"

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

# 发起率(分子) 汇总
# 发起率(分母) 汇总
# 命中率(分子) 汇总
# 命中率(分母) 汇总
# 滞留率(分子) 汇总
# 滞留率(分母) 汇总
  


query_1="
select  'ZHLP_0272' as quota_code                                          --指标代码
             ,'' as quota_code_name                                        --指标名称
             ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
             ,count(distinct t1.registno) as statistic_num                 --统计值
             ,t2.check_comcode as comcode                                  --所属机构代码
      from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
       and   to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
       and   to_date(t1.createtime) <= date_sub('${currenttime}',1)
  group by   t2.check_comcode   --发起率(分子) 汇总  命中率(分母) 汇总

union all 

select  'ZHLP_0273' as quota_code                                          --指标代码
             ,'' as quota_code_name                                        --指标名称
             ,date_sub('${currenttime}',1)  as statistic_time              --统计时间 20210121
             ,count(distinct t1.registno) as statistic_num                 --统计值
             ,t2.check_comcode as comcode                                  --所属机构代码             
      from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('branchriskaudit') 
       and   to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
       and   to_date(t1.createtime) <= date_sub('${currenttime}',1)      
  group by   t2.check_comcode   --发起率(分母) 汇总 

union all 

select  'ZHLP_0275' as quota_code                                          --指标代码
             ,'' as quota_code_name                                        --指标名称
             ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
             ,count(distinct t1.registno) as statistic_num                 --统计值
             ,t2.check_comcode as comcode                                  --所属机构代码            
      from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
       and   to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
       and   to_date(t1.createtime) <= date_sub('${currenttime}',1)
       and   t2.Claim_Ind = '1'       
  group by   t2.check_comcode   --命中率(分子) 汇总

union all 

select  'ZHLP_0312' as quota_code                                          --指标代码
             ,'' as quota_code_name                                        --指标名称
             ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
             ,sum(Estimt_Loss_amt) as statistic_num                 --统计值
             ,t2.check_comcode as comcode                                  --所属机构代码            
      from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
       and   to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
       and   to_date(t1.createtime) <= date_sub('${currenttime}',1)
       and   t2.Claim_Ind = '1'       
  group by   t2.check_comcode    /* 命中率(分子) 汇总  2021-03-22 新增指标 */   
     

union all

select   'ZHLP_0277' as quota_code                                     --指标代码
         ,'' as quota_code_name                                        --指标名称
         ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
         ,count(distinct t1.registno) as statistic_num                 --统计值
         ,t2.check_comcode as comcode                                  --所属机构代码         
  from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
       and   to_date(t1.createtime) >= date_sub(date_sub('${currenttime}',1),9)
       and   to_date(t1.createtime) <= date_sub('${currenttime}',1)
       and   (t1.endtime is null or t1.endtime = '') --任务结束时间 
  group by   t2.check_comcode   --滞留率(分子) 汇总 
    
union all

select  'ZHLP_0311' as quota_code                                     --指标代码
        ,'' as quota_code_name                                        --指标名称
        ,date_sub('${currenttime}',1) as statistic_time               --统计时间 20210121
        ,count(distinct t1.registno) as statistic_num                 --统计值
        ,t2.check_comcode as comcode                                  --所属机构代码
 from   ${owner_1}.tmp_claim_regist_base_info_10 t1
inner join   ${owner_1}.claim_regist_base_info t2
        on   t1.registno = t2.registno
     where   t2.part_zone = '20210326'
       and   lower(t1.tasktype) in ('riskauditsiusurvey','riskauditnormalsurvey') 
       and   (case when month(date_sub('${currenttime}',1))=1
                   then date_format(t1.createtime,'yyyy') = year(date_sub('${currenttime}',1))-1
                   else to_date(t1.createtime) <= date_sub('${currenttime}',1) and to_date(t1.createtime) >= trunc(date_sub('${currenttime}',1),'YYYY')
               end --如果当前月份是1月份，就取去年全年时间的数据，如果不是1月份，就是当年一月份到上一个月份所有的数据
             )    -- 定义：如果当年一月未过完则取上一年度全年数据并除全年经过月数，如果当年一月已经过完，则取当年数据并除全年经过月数
  group by   t2.check_comcode  --滞留率(分母) 汇总 
"

#配件商相关
query_2="
select 'ZHLP_0479'                                 as quota_code,             --指标代码
       '配件商数'                                  as quota_code_name,          --指标名称
       date_sub('${currenttime}',1)                as statistic_time,              --统计时间
       count(1)                                    as statistic_num,          --统计值(或金额)
       Supply_scope                                as comcode               --所属机构代码
       
  from ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO
 group by Supply_scope

union all

select 'ZHLP_0479'                                 as quota_code,             --指标代码
       '配件商总公司数'                            as quota_code_name,          --指标名称
       date_sub('${currenttime}',1)                as statistic_time,              --统计时间
       count(1)                                    as statistic_num,          --统计值(或金额)
       '0000000000'                                as comcode               --所属机构代码
       
  from ${owner_1}.claim_auto_parts_supplier_info_1  
/*  
union all

--报供金额转化率_分子(已成交的配件金额)_ZHLP_0489
select 'ZHLP_0489'                                                              as quota_code,              --指标代码
       '报供金额转化率_分子(已成交的配件金额)'                                  as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                                             as statistic_time,          --统计时间
       sum(Sum_Verify_Loss_Amt)                                                 as statistic_num,           --统计值(或金额)
       Emp_Org_No                                                               as comcode                  --所属机构代码
  from (select distinct 
               a.Regist_No,
               a.Loss_Aprv_No,
               a.Sum_Verify_Loss_Amt,
               a.Emp_Org_No
          from ${owner_1}.CLAIM_REPORT_BASE_INFO a
         where a.Directbuy_Ind='1'  --直供标识
           and a.Verify_Flag in ('1','3') --核损通过标记,1,3标识核损通过
           and to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)
        ) t1
 group by Emp_Org_No

union all

--报供金额转化率_分母(所有询价配件金额)_ZHLP_0490

select 'ZHLP_0490'                                                              as quota_code,              --指标代码
       '报供金额转化率_分母(所有询价配件金额)'                                  as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                                             as statistic_time,          --统计时间
       sum(amount)                                                              as statistic_num,           --统计值(或金额)
       Emp_Org_No                                                               as comcode                  --所属机构代码
  from (select a.Regist_No,
               a.Loss_Aprv_No,
               a.Inquiry_No,
               a.Emp_Org_No,
               b.partnum,
               b.quoteprice, 
               (b.partnum*b.quoteprice)as amount  
          from ${owner_1}.CLAIM_REPORT_BASE_INFO a
         inner join ch_zjc.clmbusi_prplcarparts b --询价配件信息表
            on a.Inquiry_No = b.ccicinquiryno
         where to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)
           and b.dml_type <> 'D'
        ) t1
 group by Emp_Org_No
*/
union all

--报供转化率_分子(已成交的配件数量)_ ZHLP_0486
select 'ZHLP_0486'                           as quota_code,              --指标代码
       '报供转化率_分子(已成交的配件数量)'   as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)          as statistic_time,          --统计时间
     /*  sum(Quantity)                         as statistic_num,         统计值(或金额)  2021-03-15 淼姐 需求变更*/
       count(Loss_Aprv_No)                 as statistic_num,            --统计值(或金额) /* 2021-03-15 淼姐 需求变更,重写统计值 */ 
       Emp_Org_No                            as comcode                  --所属机构代码
  from (select a.Loss_Aprv_No,              
               a.Emp_Org_No 
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a  /* 2021-03-15，淼姐需求变更原表 CLAIM_REPORT_BASE_INFO 替换为 CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO */
 where a.part_zone = '20210326'
   and a.Directbuy_Ind='1'  --直供标识
 --  and a.Verify_Flag in ('1','3') 核损通过标记,1,3标识核损通过
   and to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
        ) t1
group by Emp_Org_No

union all 

--报供转化率_分母(所有询价配件数量)_ZHLP_0487

select 'ZHLP_0487'                              as quota_code,              --指标代码
       '报供转化率_分母(所有询价配件数量)'      as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)             as statistic_time,          --统计时间
       /* sum(t2.partnum)                       as statistic_num,           统计值(或金额) 2021-03-15,淼姐需求变更 */
       count(t1.Loss_Aprv_No)                   as statistic_num,           --统计值(或金额)
       t1.Emp_Org_No                            as comcode                  --所属机构代码
  from (select a.Regist_No, 
               a.Loss_Aprv_No, 
               a.Inquiry_No, 
               a.Emp_Org_No
          from ${owner_1}.CLAIM_REPORT_BASE_INFO a 
         where to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) /* 20210317 由月统计修改为年 */
          /*  and  a.Verify_Flag in ('1', '3')--核损通过标记,1,3标识核损通过 2021-03-15 淼姐需求变更 */  
        ) t1
-- inner join ch_zjc.clmbusi_prplcarparts t2 --询价配件信息表
--        on t1.Inquiry_No = t2.ccicinquiryno
-- where t2.dml_type <> 'D'
group by Emp_Org_No

union all
--报价时效_分子_ZHLP_0481

select 'ZHLP_0481'                                                              as quota_code,              --指标代码
       '报价时效_分子'                                                          as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                                             as statistic_time,          --统计时间
       sum((unix_timestamp(t1.endtime)-unix_timestamp(t1.createtime))) /60      as statistic_num,           /* 统计值(或金额) 2021-03-22 修改统计值 */
       t1.lossapprovalcomcode                                                   as comcode                  --所属机构代码
  from (select inquiryno,          
              createtime,         
              endtime,            
              lossapprovalcomcode
         from ${owner_1}.CLAIM_QUOTED_PRICE_INFO a
        where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
     group by inquiryno
              ,createtime
              ,endtime
              ,lossapprovalcomcode) t1
  group by t1.lossapprovalcomcode              

union all 
--报价时效_分母_ZHLP_0478
 
select 'ZHLP_0478'                                                              as quota_code,             --指标代码
       '报价时效_分母'                                                          as quota_code_name,        --指标名称
       date_sub('${currenttime}',1)                                             as statistic_time,         --统计时间
       count(inquiryno)                                                         as statistic_num,          --统计值(或金额)
       t1.lossapprovalcomcode                                                   as comcode                 --所属机构代码
  from (select inquiryno,          
              createtime,         
              endtime,            
              lossapprovalcomcode
         from ${owner_1}.CLAIM_QUOTED_PRICE_INFO a
        where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
     group by inquiryno
              ,createtime
              ,endtime
              ,lossapprovalcomcode) t1
  group by t1.lossapprovalcomcode              
 
union all  
--品牌件金额占比_分子_品牌金额和_ZHLP_0476
select 'ZHLP_0476'                                 as quota_code,              --指标代码
       '品牌件金额占比_分子_品牌金额和'            as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       sum(Sum_Loss_Apprv_Amt)                     as statistic_num,           --统计值(或金额)
       Emp_Org_No                                  as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  where a.part_zone='20210326'
    and Chg_Part_Price_Plan in ('0','2','4','5')  --0,空值：适用价 1：厂方指导价 2：品牌价 3：原厂价 4：适用价 5: 历史价(大地价)
    and to_date(Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
 group by Emp_Org_No

union all

--品牌件金额占比_分母_金额和_ZHLP_0477
select 'ZHLP_0477'                                 as quota_code,              --指标代码
       '品牌件金额占比_分母_金额和'                as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       sum(Sum_Loss_Apprv_Amt)                  as statistic_num,           --统计值(或金额)
       Emp_Org_No                                  as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
 where a.part_zone='20210326'
   and to_date(Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
 group by Emp_Org_No

union all

--直供指数_分子_直供金额和_ZHLP_0480

select 'ZHLP_0480'                                 as quota_code,              --指标代码  /* 2021-03-10，淼姐需求变更,原0483变更为0480 */
       '直供指数_分子_直供金额和'                  as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       sum(Sum_Loss_Apprv_Amt)                  as statistic_num,           --统计值(或金额)
       Emp_Org_No                                  as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
 where a.part_zone='20210326'
  /* and (4s_Amt is not null and 4s_Amt<>0) */ 
  /* and (Safe_Ref_Amt is not null and Safe_Ref_Amt<>0) */   /* 2021-03-10，淼姐需求变更 */
   and to_date(Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
 group by Emp_Org_No
 
 
union all 

select 'ZHLP_0483'                                 as quota_code,              --指标代码  /* 2021-03-10，淼姐需求变更,新增'核损通过直供配件金额' */
       '直供指数_分子_核损通过直供配件金额'        as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       sum(Sum_Loss_Apprv_Amt)                     as statistic_num,           --统计值(或金额)
       Emp_Org_No                                  as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
 where a.part_zone='20210326'
   and a.Safe_4s_Amt <> 0
   and to_date(Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
 group by Emp_Org_No 

union all

--直供指数_分母_4s金额和_ZHLP_0484

select 'ZHLP_0484'                                 as quota_code,              --指标代码
       '直供指数_分母_4s金额和'                    as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       sum(Chg_Part_Quantity*Safe_4s_Amt)          as statistic_num,           --统计值(或金额)
       Emp_Org_No                                  as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
 where a.part_zone='20210326'
   and to_date(Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
   and a.Safe_4s_Amt <> 0     /* 2021-03-10，淼姐需求变更 */ 
 group by Emp_Org_No

"
# 外修相关
query_3="
--外修费用成本率_分子_外修配件修复费用_ZHLP_0493 

select 'ZHLP_0493'                               as quota_code,              --指标代码
       '外修费用成本率_分子_外修配件修复费用'    as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)              as statistic_time,          --统计时间
       sum(a.Sum_Loss_Aprv_Amt)                  as statistic_num,           --统计值(或金额)
       a.Org_No                                  as comcode                  --所属机构代码
 from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
where a.part_zone='20210326'
  and to_date(a.Aprv_Ed_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
  and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
  and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
  and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
  and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
  and a.Loss_Aprv_Ref_Amt is not null 
  and a.Loss_Aprv_Ref_Amt<>0 
group by a.Org_No

union all
--外修费用成本率_分母_外修配件参考价_ZHLP_0494 

select 'ZHLP_0494'                                  as quota_code,              --指标代码
       '外修费用成本率_分母_外修配件参考价'         as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                 as statistic_time,          --统计时间
       sum(a.Loss_Aprv_Ref_Amt)           as statistic_num,           --统计值(或金额)
       a.Org_No                                    as comcode                  --所属机构代码
from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
where a.part_zone='20210326'
  and to_date(a.Aprv_Ed_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
  and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
  and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
  and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
  and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
group by a.Org_No

union all

--外修减损金额_ZHLP_0495
select 'ZHLP_0495'                                as quota_code,              --指标代码
       '外修减损金额'                             as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)               as statistic_time,          --统计时间
       cast(b.Loss_Aprv_Ref_Amt- t1.Sum_Loss_Aprv_Amt as decimal(22,9))               as statistic_num,           --统计值(或金额)
       t1.Org_No                                  as comcode                  --所属机构代码
from  (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
              a.Org_No                         
         from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
        where a.part_zone='20210326' 
          and to_date(a.Aprv_Ed_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
          and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
          and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
          and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
          and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
          and a.Loss_Aprv_Ref_Amt is not null 
          and a.Loss_Aprv_Ref_Amt <>0 
        group by a.Org_No
       ) t1
inner join (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                   a.Org_No
              from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
             where a.part_zone='20210326' 
               and to_date(a.Aprv_Ed_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
               and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
               and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
               and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
               and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
             group by a.Org_No
           )  b
on t1.Org_No=b.Org_No

union all

--维修成功率_分子_维修成功总量_ZHLP_0497

select 'ZHLP_0497'                                 as quota_code,              --指标代码
       '维修成功率_分子_维修成功总量'              as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       count(a.Part_Nm)                           as statistic_num,           --统计值(或金额)
       a.Org_No                                   as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
 where a.part_zone='20210326' 
   and a.Repair_Status_Cd in ('7','8','9','10','11')   --维修状态：7：维修完成待送货8：送货失败待返工 9：送货成功-外修成功  10：返工失败 11：返工成功-外修成功 
   and a.Verify_Cd in('1','3')  --核损标志(0初始值/1通过/2不通过/3自动核损通过/8已经被核损过/9待核损)  
   and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复 
   and to_date(a.End_Case_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
   and to_date(a.End_Case_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
 group by a.Org_No

 union all
 
--维修成功率_分母_维修总量_ZHLP_0498
select 'ZHLP_0498'                                 as quota_code,              --指标代码
       '维修成功率_分母_维修总量'                  as quota_code_name,         --指标名称
       date_sub('${currenttime}',1)                as statistic_time,          --统计时间
       count(a.Part_Nm)                           as statistic_num,           --统计值(或金额)
       a.Org_No                                   as comcode                  --所属机构代码
  from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
 where a.part_zone='20210326' 
   and a.Repair_Status_Cd in ('6','7','8','9','10','11')   --维修状态：7：维修完成待送货8：送货失败待返工 9：送货成功-外修成功  10：返工失败 11：返工成功-外修成功 
   and a.Verify_Cd in('1','3')  --核损标志(0初始值/1通过/2不通过/3自动核损通过/8已经被核损过/9待核损)  
   and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复 
   and to_date(a.End_Case_Dttm)<=date_sub('${currenttime}',1) --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值
   and to_date(a.End_Case_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
 group by a.Org_No
 
 -- 20210222 新增 人伤 伤残指数 分子
 -- 20210222 新增 人伤 伤残指数 分目
 union all
 
 select 'ZHLP_0251'                              as quota_code,
       ''                                       as quota_code_name,
       date_sub('${currenttime}',1)             as statistic_time,
       sum(cast(a.maimed_num as decimal(22,9))) as statistic_num,
       a.certa_comcode                          as comcode
  from ${owner_1}.claim_person_loss_approval a
   where a.part_zone = '20210326'
   and injury_dt_ind = '1'
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(a.verifyenddate) <= date_sub('${currenttime}',1)
 group by a.certa_comcode
 
union all 
 
select 'ZHLP_0252'                             as quota_code,
       ''                                      as quota_code_name,
       date_sub('${currenttime}',1)            as statistic_time,
       count(distinct a.Item_no)                         as statistic_num,
       a.certa_comcode                         as comcode
  from ${owner_1}.claim_person_loss_approval a
   where a.part_zone = '20210326'
   and injury_dt_ind = '1'
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(a.verifyenddate) <= date_sub('${currenttime}',1)
 group by a.certa_comcode  
 
 union all
 
 select 'ZHLP_0251'                              as quota_code,
       ''                                       as quota_code_name,
       add_months(date_sub('${currenttime}',1),-12)             as statistic_time,
       sum(cast(a.maimed_num as decimal(22,9))) as statistic_num,
       a.certa_comcode                          as comcode
  from ${owner_1}.claim_person_loss_approval a
   where a.part_zone = '20210326'
   and injury_dt_ind = '1'
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(a.verifyenddate) <= add_months(date_sub('${currenttime}',1),-12)
 group by a.certa_comcode
 
union all 
 
select 'ZHLP_0252'                             as quota_code,
       ''                                      as quota_code_name,
       add_months(date_sub('${currenttime}',1),-12)            as statistic_time,
       count(distinct a.Item_no)                         as statistic_num,
       a.certa_comcode                         as comcode
  from ${owner_1}.claim_person_loss_approval a
   where a.part_zone = '20210326'
   and injury_dt_ind = '1'
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(a.verifyenddate) <= add_months(date_sub('${currenttime}',1),-12)
 group by a.certa_comcode  

"



# 指标数据插入分区临时表
query_4="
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
       'CLAIM_QUOTA_BUSINESS_02.sh'  as etl_job,
       ''                            as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_zyy} t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.comcode
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
  
union all  
  
select 'ZHLP_0491'                                 as quota_code,              --指标代码
       ''                                          as quota_code_name,           --指标名称
       date_sub('${currenttime}',1)                as statistic_time,               --统计时间
       cast(count(distinct a.factorycode) as string)  as statistic_num,          --统计值(或金额)
       f.org_code                                  as comcode,                --所属机构代码
       e.levl_1_cmpn_no                            as comcode1,
       e.levl_2_cmpn_no                            as comcode2,
       e.levl_3_cmpn_no                            as comcode3,
       e.levl_4_cmpn_no                            as comcode4,
       e.levl_5_cmpn_no                            as comcode5,
       e.levl_6_cmpn_no                            as comcode6,
       a.province                                  as province_code,               --行政区_省代码
       a.city                                      as city_code,               --行政区_市代码
       a.District                                  as county_code,               --行政区_区代码
        date_format('${currenttime}', 'yyyy-MM-dd HH:mm:ss') as crt_time,
       'I'                                         as etl_stat_cd,
       ''                                          as etl_sys_cd,
       'CLAIM_QUOTA_BUSINESS_02.sh'                as etl_job,
       ''                                          as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock       
  from ${owner_1}.CLAIM_REPAIR_REGION_INFO a
  left join ${owner_2}.dt_damage_t_pub_policy_region_cfg f   -- ch_zyy_zhlp.dt_damage_t_pub_policy_region_cfg
    on a.province = f.province_code
   and a.city=f.city_code
   and a.District = f.county_code
  left join ${owner_2}.employee_company_structure_bussiness_A e
    on f.org_code = e.company_no 
 group by a.province,
          a.City,
          a.District,
          f.org_code,      
          e.levl_1_cmpn_no,
          e.levl_2_cmpn_no,
          e.levl_3_cmpn_no,
          e.levl_4_cmpn_no,
          e.levl_5_cmpn_no,
          e.levl_6_cmpn_no
"

#指标数据插入投递表
query_5="
alter table ${owner_2}.tmp_claim_quota_business_02_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_claim_quota_business_02_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_claim_quota_business_02_send partition(part_zone = '${part_zone}')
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
from ${owner_2}.claim_quota_business_02 t1 
left join ${owner_2}.tmp_claim_quota_business_02_part t2 
  on t1.Quota_Cd = t2.quota_code 
  and t1.Stat_Dt = t2.statistic_time 
  and t1.Org_Cd = t2.comcode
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
from ${owner_2}.tmp_claim_quota_business_02_part t1 
"


#  指标数据插入分区表
query_6="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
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
from ${owner_2}.tmp_claim_quota_business_02_part   
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-指标-ZHLP_0272，发起率(分子) 汇总 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0273，发起率(分母) 汇总 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0275，命中率(分子) 汇总 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0272，命中率(分母) 汇总 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0277，滞留率(分子) 汇总 数据插入临时表"   ${logfile}
Shlog "INFO" "        指标-ZHLP_0272，滞留率(分母) 汇总 数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"


Shlog "INFO" "query_2-指标-配件商相关基础数据 数据插入临时表"   ${logfile}
Insert_Append "${query_2}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-指标-外修相关基础数据 数据插入临时表"   ${logfile}
Insert_Append "${query_3}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_4}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_6-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
#KINIT_PARAM_S=$KINIT_PARAM
#Shlog "INFO" "发送数据到kafka"   ${logfile}
#Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_02" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_BUSINESS_02.sh"   ${logfile}
Shlog "INFO" "车物-查勘-风险审核指标"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


