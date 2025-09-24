#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_FACTORY.sh
#脚本功能:      厂商指标信息（外修厂、配件商）CLAIM_QUOTA_FACTORY
#编写人  :      wz
#编写日期:      2021-02-5 初次编写的日期           
#修改记录:      2021-05-27 修改配件商逻辑         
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
sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`
part_zone=${v_end_date//-/}
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_zyy="${owner_2}.temp_CLAIM_QUOTA_FACTORY"
tmp_table_part="${owner_2}.temp_CLAIM_QUOTA_FACTORY_part"
tmp_table_send="${owner_2}.temp_CLAIM_QUOTA_FACTORY_send"
table="${owner_2}.CLAIM_QUOTA_FACTORY"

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


query_1="   
select 'ZHLP_0486'                           as Quota_Cd,              --指标代码
       '报供转化率_分子(已成交的配件数量)'      as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)          as Stat_Dt,          --统计时间
       sum(c.Chg_Part_Quantity)              as Stat_Num_Amt,           --统计值(或金额) 
       c.Auto_parts_supplier_name            as Fac_Nm,
       c.Auto_parts_supplier_code            as Fac_Cd,                                   
       c.Emp_Org_No                          as Org_Cd,                   --所属机构代码
       c.cooperationstatus                   as Valid_Ind
  from (select t1.regist_no
               ,t1.Loss_Aprv_No
               ,t1.systemcompcode
               ,t1.ispick
               ,t1.Sum_Loss_Apprv_Amt
               ,t1.Veh_Kind_Cd
               ,t1.username
               ,t1.actuallicenseno
               ,t1.Emp_Org_No
               ,t1.typename
               ,t1.Chg_Part_Quantity
               ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
               ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
               ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
               ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
from (select a.regist_no 
       ,a.Loss_Aprv_No
       ,a.systemcompcode       
       ,a.Chg_Part_Quantity
       ,'1' as ispick
       ,a.Sum_Loss_Apprv_Amt
       ,a.Veh_Kind_Cd
       ,a.username
       ,a.actuallicenseno
       ,a.Emp_Org_No
       ,case when b.typename='微信' 
             then b.sellername 
             else b.typename 
         end as typename
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
    on trim(a.Inquiry_No) = trim(b.inquiryno)
   and trim(a.partstandardcode) = trim(b.partstandardcode)
   and trim(a.partstandard) = trim(b.partstandard) 
 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
--   and a.part_zone='${part_zone}' 
   and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
   and b.ispick = '1'
   
union all    
      
      select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode
             ,a.Chg_Part_Quantity             
             ,'0' as ispick
             ,a.Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
            left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
                  -- and a.part_zone='${part_zone}' 
                    
                   and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                                                      -- and a.part_zone='${part_zone}'
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1') b where a.systemcompcode = b.systemcompcode
                                  )  -- lm_tmp_zg_result_sep_01
             ) b 
         on  a.systemcompcode = b.systemcompcode 
       where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
        -- and  a.part_zone='${part_zone}' 
         ) t1  
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c  
 group by  c.Auto_parts_supplier_name,
           c.Auto_parts_supplier_code,
           c.Emp_Org_No,              
           c.cooperationstatus        

union all 
 
--报供转化率_分母(所有询价配件数量)_ZHLP_0487  -- 完成

select 'ZHLP_0487'                              as Quota_Cd,              --指标代码
       '报供转化率_分母(所有询价配件数量)'         as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)             as Stat_Dt,          --统计时间    
       sum(c.quantity)                          as Stat_Num_Amt,           --统计值(或金额)
       c.Auto_parts_supplier_name               as Fac_Nm,
       c.Auto_parts_supplier_code               as Fac_Cd,                                   
       c.Emp_Org_No                             as Org_Cd,                   --所属机构代码
       c.cooperationstatus                      as Valid_Ind
  from (select t1.regist_no
       ,t1.Loss_Aprv_No      
       ,t1.ispick            
       ,t1.Quantity
       ,t1.Emp_Org_No
       ,t1.typename
      
       ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
       ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
       ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
       ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
from (

select a.id
       ,a.Regist_No
       ,a.Loss_Aprv_No
       ,a.Inquiry_No
       ,a.partstandardcode
       ,'1' as ispick
       ,a.Quantity
       ,a.vehicle
       ,a.Emp_Org_No
       ,a.Directbuy_Ind
       ,case when b.typename='微信' then b.sellername else b.typename end as typename  
from ${owner_1}.CLAIM_REPORT_BASE_INFO a 
left join ${owner_1}.tmp_CLAIM_REPORT_BASE_INFO_01 b 
       on trim(a.id ) = trim(b.id)
    where  b.ispick='1'
      and  to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
      and  to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
   
union   

select a.id
       ,a.Regist_No
       ,a.Loss_Aprv_No
       ,a.Inquiry_No
       ,a.partstandardcode
       ,'0' as ispick
       ,a.Quantity
       ,a.vehicle
       ,a.Emp_Org_No
       ,a.Directbuy_Ind
       ,'无属地汽配商' as typename  
  from ${owner_1}.CLAIM_REPORT_BASE_INFO a 
inner join (select  distinct a.id     
              from ${owner_1}.CLAIM_REPORT_BASE_INFO a 
         left join (select id from ${owner_1}.tmp_CLAIM_REPORT_BASE_INFO_01 where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b 
                on trim(a.id ) = trim(b.id)
             where  to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
               and not exists ( select 1 
                                  from (select a.id
                                             ,a.Regist_No
                                             ,a.Loss_Aprv_No
                                             ,a.Inquiry_No
                                             ,a.partstandardcode
                                             ,'1' as ispick
                                             ,a.Quantity
                                             ,a.vehicle
                                             ,a.Emp_Org_No
                                             ,a.Directbuy_Ind
                                             ,case when b.typename='微信' then b.sellername else b.typename end as typename  
                                        from ${owner_1}.CLAIM_REPORT_BASE_INFO a 
                                   left join ${owner_1}.tmp_CLAIM_REPORT_BASE_INFO_01 b 
                                          on trim(a.id ) = trim(b.id)
                                       where  b.ispick='1'
                                         and  to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
                                         and  to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
                                      ) b 
                                where a.id = b.id ) 
           ) t2
      on a.id = t2.id  
    where to_date(a.Aprv_Ed_Dt) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
      
      ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
 group by c.Auto_parts_supplier_name,
          c.Auto_parts_supplier_code,
          c.Emp_Org_No,              
          c.cooperationstatus        
union all

--品牌件金额占比_分子_品牌金额和_ZHLP_0476  -- 完成
select 'ZHLP_0476'                                  as Quota_Cd              --指标代码
       ,'品牌件金额占比_分子_品牌金额和'               as Fac_Nm         --指标名称
       ,date_sub('${currenttime}',1)                as Stat_Dt          --统计时间
       ,sum(c.Sum_Loss_Apprv_Amt)                   as Stat_Num_Amt           --统计值(或金额)
       ,c.Auto_parts_supplier_name                   as Fac_Nm
       ,c.Auto_parts_supplier_code                   as Fac_Cd                                   
       ,c.Emp_Org_No                                as Org_Cd                  --所属机构代码
       ,c.cooperationstatus                         as Valid_Ind       
  from ( select t1.regist_no
                 ,t1.Loss_Aprv_No
                 ,t1.systemcompcode
                 ,t1.ispick
                 ,t1.Safe_4s_Amt
                 ,t1.Sum_Loss_Apprv_Amt
                 ,t1.Veh_Kind_Cd
                 ,t1.username
                 ,t1.actuallicenseno
                 ,t1.Emp_Org_No
                 ,t1.typename
                 ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
                 ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
                 ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
                 ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
from (select a.regist_no 
       ,a.Loss_Aprv_No
       ,a.systemcompcode       
       ,a.Safe_4s_Amt
       ,'1' as ispick
       ,a.Sum_Loss_Apprv_Amt
       ,a.Veh_Kind_Cd
       ,a.username
       ,a.actuallicenseno
       ,a.Emp_Org_No
       ,case when b.typename='微信' 
             then b.sellername 
             else b.typename 
         end as typename
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
    on trim(a.Inquiry_No) = trim(b.inquiryno)
   and trim(a.partstandardcode) = trim(b.partstandardcode)
   and trim(a.partstandard) = trim(b.partstandard) 
 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
  -- and a.part_zone='${part_zone}' 
   and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
   and b.ispick = '1' and a.Chg_Part_Price_Plan in ('0','2','4','5')
   
union all    
      
      select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode
             ,a.Safe_4s_Amt             
             ,'0' as ispick
             ,a.Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
             left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                 --  and a.part_zone='${part_zone}'
                       
                   and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
                                                     --  and a.part_zone='${part_zone}' 
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1' 
                                                       and a.Chg_Part_Price_Plan in ('0','2','4','5') 
                                                  ) b 
                                     where  a.systemcompcode = b.systemcompcode
                                                    ) 
                   and  a.Chg_Part_Price_Plan in ('0','2','4','5')               
             ) b 
         on  a.systemcompcode = b.systemcompcode 
        where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
        --  and a.part_zone='${part_zone}'  
         ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
 group by  c.Auto_parts_supplier_name,
           c.Auto_parts_supplier_code,
           c.Emp_Org_No,               
           c.cooperationstatus        
union all

--品牌件金额占比_分母_金额和_ZHLP_0477  -- 完成
select 'ZHLP_0477'                                 as Quota_Cd,              --指标代码
       '品牌件金额占比_分母_金额和'                  as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)                as Stat_Dt,          --统计时间
       sum(c.Sum_Loss_Apprv_Amt)                   as Stat_Num_Amt,           --统计值(或金额)
       c.Auto_parts_supplier_name                  as Fac_Nm,
       c.Auto_parts_supplier_code                  as Fac_Cd,                                  
       c.Emp_Org_No                                as Org_Cd,                   --所属机构代码 
       c.cooperationstatus                         as Valid_Ind       
  from ( select t1.regist_no
                ,t1.Loss_Aprv_No
                ,t1.systemcompcode
                ,t1.ispick
                ,t1.Sum_Loss_Apprv_Amt
                ,t1.Veh_Kind_Cd
                ,t1.username
                ,t1.actuallicenseno
                ,t1.Emp_Org_No
                ,t1.typename
                ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
                ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
                ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
                ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
         from ( select a.regist_no 
                       ,a.Loss_Aprv_No
                       ,a.systemcompcode           
                       ,'1' as ispick
                       ,a.Sum_Loss_Apprv_Amt
                       ,a.Veh_Kind_Cd
                       ,a.username
                       ,a.actuallicenseno
                       ,a.Emp_Org_No
                       ,case when b.typename='微信' 
                             then b.sellername 
                             else b.typename 
                         end as typename
                 from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                   on trim(a.Inquiry_No) = trim(b.inquiryno)
                  and trim(a.partstandardcode) = trim(b.partstandardcode)
                  and trim(a.partstandard) = trim(b.partstandard) 
                where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
               --   and a.part_zone='${part_zone}'
                  and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
                  and b.ispick = '1' 
   
   union all


   select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode                   
             ,'0' as ispick
             ,a.Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
             left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
                   -- and a.part_zone='${part_zone}' 
                    
                    and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                                                    --   and a.part_zone='${part_zone}'
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1'                                                       
                                                    ) b 
                                              where a.systemcompcode = b.systemcompcode )  -- lm_tmp_zg_result_sep_01
                     
             ) b 
         on  a.systemcompcode = b.systemcompcode
         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
         --  and a.part_zone='${part_zone}'
       ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c  
 group by  c.Auto_parts_supplier_name, 
           c.Auto_parts_supplier_code,
           c.Emp_Org_No,               
           c.cooperationstatus       

union all

--直供指数_分子_直供金额和_ZHLP_0480
select 'ZHLP_0480'                               as Quota_Cd,              --指标代码  /* 2021-03-10，淼姐需求变更,原0483变更为0480 */
       '直供指数_分子_直供金额和'                  as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)              as Stat_Dt,          --统计时间
       sum(c.Sum_Loss_Apprv_Amt)                 as Stat_Num_Amt,           --统计值(或金额)
       c.Auto_parts_supplier_name                as Fac_Nm,
       c.Auto_parts_supplier_code                as Fac_Cd, 
       c.Emp_Org_No                              as Org_Cd,
       c.cooperationstatus                       as Valid_Ind    
  from ( select t1.regist_no
                 ,t1.Loss_Aprv_No
                 ,t1.systemcompcode
                 ,t1.ispick               
                 ,t1.Sum_Loss_Apprv_Amt
                 ,t1.Veh_Kind_Cd
                 ,t1.username
                 ,t1.actuallicenseno
                 ,t1.Emp_Org_No
                 ,t1.typename
                 ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
                 ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
                 ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
                 ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
  
          from (select a.regist_no 
               ,a.Loss_Aprv_No
               ,a.systemcompcode       
               
               ,'1' as ispick
               ,a.Sum_Loss_Apprv_Amt
               ,a.Veh_Kind_Cd
               ,a.username
               ,a.actuallicenseno
               ,a.Emp_Org_No
               ,case when b.typename='微信' 
                     then b.sellername 
                     else b.typename 
                 end as typename
          from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
     left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
            on trim(a.Inquiry_No) = trim(b.inquiryno)
           and trim(a.partstandardcode) = trim(b.partstandardcode)
           and trim(a.partstandard) = trim(b.partstandard) 
         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
       --    and a.part_zone='${part_zone}'
           and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
           and b.ispick = '1'
   
union all    
      
      select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode                   
             ,'0' as ispick
             ,a.Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
             left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                  --  and a.part_zone='${part_zone}'
                   
                   and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                                                    --   and a.part_zone='${part_zone}'
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1') b where a.systemcompcode = b.systemcompcode
                                  )  -- lm_tmp_zg_result_sep_01
             ) b 
         on  a.systemcompcode = b.systemcompcode 
       where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)   
       --  and a.part_zone='${part_zone}' 
         ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
group by  c.Auto_parts_supplier_name,
          c.Auto_parts_supplier_code, 
          c.Emp_Org_No,
          c.cooperationstatus         
           
union all           
-- 完成
select 'ZHLP_0483'                                 as Quota_Cd,              --指标代码  /* 2021-03-10，淼姐需求变更,新增'核损通过直供配件金额' */
       '直供指数_分子_核损通过直供配件金额'           as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)                as Stat_Dt,          --统计时间
       sum(c.Sum_Loss_Apprv_Amt)                   as Stat_Num_Amt,           --统计值(或金额)
       c.Auto_parts_supplier_name                  as Fac_Nm,
       c.Auto_parts_supplier_code                  as Fac_Cd, 
       c.Emp_Org_No                                as Org_Cd,
       c.cooperationstatus                         as Valid_Ind
  from ( select t1.regist_no
                 ,t1.Loss_Aprv_No
                 ,t1.systemcompcode
                 ,t1.ispick
                 ,t1.Safe_4s_Amt
                 ,t1.Sum_Loss_Apprv_Amt
                 ,t1.Veh_Kind_Cd
                 ,t1.username
                 ,t1.actuallicenseno
                 ,t1.Emp_Org_No
                 ,t1.typename
                 ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
                 ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
                 ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
                 ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
from (select a.regist_no 
       ,a.Loss_Aprv_No
       ,a.systemcompcode       
       ,a.Safe_4s_Amt
       ,'1' as ispick
       ,a.Sum_Loss_Apprv_Amt
       ,a.Veh_Kind_Cd
       ,a.username
       ,a.actuallicenseno
       ,a.Emp_Org_No
       ,case when b.typename='微信' 
             then b.sellername 
             else b.typename 
         end as typename
  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
    on trim(a.Inquiry_No) = trim(b.inquiryno)
   and trim(a.partstandardcode) = trim(b.partstandardcode)
   and trim(a.partstandard) = trim(b.partstandard) 
 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
 --  and a.part_zone='${part_zone}'
   and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
   and b.ispick = '1' 
   and a.Safe_4s_Amt <> 0
   
union all    
      
      select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode
             ,a.Safe_4s_Amt             
             ,'0' as ispick
             ,a.Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
             left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                --   and a.part_zone='${part_zone}'
                     
                   and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                                                      -- and a.part_zone='${part_zone}'
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1') b where a.systemcompcode = b.systemcompcode
                                  )  -- lm_tmp_zg_result_sep_01
                   and a.Safe_4s_Amt <> 0               
             ) b 
         on  a.systemcompcode = b.systemcompcode
         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
          -- and a.part_zone='${part_zone}'         
         ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
 group by    c.Auto_parts_supplier_name,
            c.Auto_parts_supplier_code, 
            c.Emp_Org_No,
            c.cooperationstatus        
 
 
       
 union all
 
 --直供指数_分母_4s金额和_ZHLP_0484  -- 完成

select 'ZHLP_0484'                                 as Quota_Cd,              --指标代码
       '直供指数_分母_4s金额和'                      as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)                as Stat_Dt,          --统计时间
       sum(c.Sum_Loss_Apprv_Amt)                   as Stat_Num_Amt,           --统计值(或金额)
       c.Auto_parts_supplier_name                  as Fac_Nm,
       c.Auto_parts_supplier_code                  as Fac_Cd, 
       c.Emp_Org_No                                as Org_Cd,
       c.cooperationstatus                        as Valid_Ind
  from (select t1.regist_no
               ,t1.Loss_Aprv_No
               ,t1.systemcompcode
               ,t1.ispick
               ,t1.Sum_Loss_Apprv_Amt
               ,t1.Veh_Kind_Cd
               ,t1.username
               ,t1.actuallicenseno
               ,t1.Emp_Org_No
               ,t1.typename
               ,case when (t2.Auto_parts_supplier_name is null or t2.Auto_parts_supplier_name = '') then '无属地汽配商' else t2.Auto_parts_supplier_name end as Auto_parts_supplier_name   --配件商名称
               ,case when (t2.Auto_parts_supplier_code is null or t2.Auto_parts_supplier_code = '') then '0' else t2.Auto_parts_supplier_code end as Auto_parts_supplier_code   --配件商代码
               ,case when (t2.cooperationstatus is null or t2.cooperationstatus = '') then '0' else t2.cooperationstatus end as cooperationstatus   --合作状态
               ,case when (t2.Supply_scope is null or t2.Supply_scope = '') then '无属地汽配商' else t2.Supply_scope end as supplyscopecode   --供货范围
         from (select a.regist_no 
                      ,a.Loss_Aprv_No
                      ,a.systemcompcode       
                      ,a.Safe_4s_Amt
                      ,'1' as ispick
                      ,(a.Safe_4s_Amt* cast(a.Chg_Part_Quantity  as decimal(22,9)))  as Sum_Loss_Apprv_Amt
                      ,a.Veh_Kind_Cd
                      ,a.username
                      ,a.actuallicenseno
                      ,a.Emp_Org_No
                      ,case when b.typename='微信' 
                            then b.sellername 
                            else b.typename 
                        end as typename
                 from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                   on trim(a.Inquiry_No) = trim(b.inquiryno)
                  and trim(a.partstandardcode) = trim(b.partstandardcode)
                  and trim(a.partstandard) = trim(b.partstandard) 
                where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                --  and a.part_zone='${part_zone}'
                  and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)     
                  and b.ispick = '1' 
                  and a.Safe_4s_Amt <> 0
   
     union all    
      
      select a.regist_no 
             ,a.Loss_Aprv_No
             ,a.systemcompcode
             ,a.Safe_4s_Amt             
             ,'0' as ispick
             ,(a.Safe_4s_Amt* cast(a.Chg_Part_Quantity  as decimal(22,9)))  as Sum_Loss_Apprv_Amt
             ,a.Veh_Kind_Cd
             ,a.username
             ,a.actuallicenseno
             ,a.Emp_Org_No
             ,'无属地汽配商' as typename
        from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
  inner join (  select distinct a.systemcompcode           
                  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
             left join (select inquiryno,partstandardcode,partstandard 
                          from  ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)) b
                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                   and trim(a.partstandard) = trim(b.partstandard) 
                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
                   -- and a.part_zone='${part_zone}'
                   
                   and not exists (select 1 from (  select a.systemcompcode       
                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1) 
                                                     --  and a.part_zone='${part_zone}' 
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1') b where a.systemcompcode = b.systemcompcode
                                  )  -- lm_tmp_zg_result_sep_01
                   and a.Safe_4s_Amt <> 0               
             ) b 
         on  a.systemcompcode = b.systemcompcode 
         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)  
        --   and a.part_zone='${part_zone}'
         ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0     
       ) c
 group by   c.Auto_parts_supplier_name,
       c.Auto_parts_supplier_code, 
       c.Emp_Org_No,
       c.cooperationstatus
           
union all
-- 完成
select 'ZHLP_0481'                                                                                                                                         as Quota_Cd,       --指标代码
       '报价时效-分子'                                                                                                                                      as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)                                                                                                                        as Stat_Dt,        --统计时间
       sum(nvl((unix_timestamp(t5.quotedate)-unix_timestamp(t5.createtime))/60/60,0))                                                                      as Stat_Num_Amt     --统计值(或金额)
       ,case when (t6.Auto_parts_supplier_name is null or t6.Auto_parts_supplier_name = '') then '无属地汽配商' else t6.Auto_parts_supplier_name end        as Fac_NM           --配件商名称
       ,case when (t6.Auto_parts_supplier_code is null or t6.Auto_parts_supplier_code = '') then '0' else t6.Auto_parts_supplier_code end                  as Fac_Cd          --配件商代码
       ,t5.lossapprovalcomcode                                                                                                                             as Org_Cd
       ,case when (t6.cooperationstatus is null or t6.cooperationstatus = '') then '0' else t6.cooperationstatus end                                       as Valid_Ind
 from (
select t4.quotedate,t4.createtime,t4.lossapprovalcomcode,t4.inquiryno,t4.typename_s
     from (
   select t3.quotedate,t3.createtime,t3.lossapprovalcomcode,t3.inquiryno,t3.typename_s
          ,row_number() over(partition by t3.inquiryno,t3.typename_s order by t3.quotedate desc) as rn  
     from (
             select t1.quotedate,t1.createtime,t1.lossapprovalcomcode,t1.inquiryno,t1.typename_s 
               from ${owner_1}.CLAIM_QUOTED_PRICE_INFO t1                 
         inner join (select inquiryno,typename_s 
                       from ${owner_1}.CLAIM_QUOTED_PRICE_INFO
                      where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
                     group by inquiryno,typename_s
                    
                    ) t2
                 on t1.inquiryno=t2.inquiryno 
                and t1.typename_s=t2.typename_s
             where  to_date(t1.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
              group by t1.quotedate,t1.createtime,t1.lossapprovalcomcode,t1.inquiryno,t1.typename_s
            ) t3
          ) t4
        where rn = 1) t5
 left  join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t6
         on locate(trim(t5.typename_s),trim(t6.Auto_parts_supplier_name))>0 
group by t6.Auto_parts_supplier_name,
         t6.Auto_parts_supplier_code, 
         t5.lossapprovalcomcode,t6.cooperationstatus

union all   
-- 完成
select 'ZHLP_0478'                                                                                                                                                         as Quota_Cd,              --指标代码
       '报价时效-分母'                                                                                                                                                      as Fac_Nm,         --指标名称
       date_sub('${currenttime}',1)                                                                                                                                        as Stat_Dt,          --统计时间
       count(nvl((unix_timestamp(t5.quotedate)-unix_timestamp(t5.createtime))/60/60,0))                                                                                    as Stat_Num_Amt           --统计值(或金额)
       ,case when (t6.Auto_parts_supplier_name is null or t6.Auto_parts_supplier_name = '') then '无属地汽配商' else t6.Auto_parts_supplier_name end                        as Fac_NM   --配件商名称
       ,case when (t6.Auto_parts_supplier_code is null or t6.Auto_parts_supplier_code = '') then '0' else t6.Auto_parts_supplier_code end                                  as Fac_Cd   --配件商代码
       ,t5.lossapprovalcomcode                    as Org_Cd
       ,case when (t6.cooperationstatus is null or t6.cooperationstatus = '') then '0' else t6.cooperationstatus end as Valid_Ind   --合作状态
 from (
select t4.quotedate,t4.createtime,t4.lossapprovalcomcode,t4.inquiryno,t4.typename_s
     from (
   select t3.quotedate,t3.createtime,t3.lossapprovalcomcode,t3.inquiryno,t3.typename_s
          ,row_number() over(partition by t3.inquiryno,t3.typename_s order by t3.quotedate desc) as rn  
     from (
             select t1.quotedate,t1.createtime,t1.lossapprovalcomcode,t1.inquiryno,t1.typename_s 
               from ${owner_1}.CLAIM_QUOTED_PRICE_INFO t1                 
         inner join (select inquiryno,typename_s 
                       from ${owner_1}.CLAIM_QUOTED_PRICE_INFO
                      where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
                     group by inquiryno,typename_s
                    
                    ) t2
                 on t1.inquiryno=t2.inquiryno 
                and t1.typename_s=t2.typename_s
             where  to_date(t1.inputtime) between trunc(date_sub('${currenttime}',1),'YYYY') and date_sub('${currenttime}',1)
              group by t1.quotedate,t1.createtime,t1.lossapprovalcomcode,t1.inquiryno,t1.typename_s
            ) t3
          ) t4
        where rn = 1) t5
  left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t6
         on locate(trim(t5.typename_s),trim(t6.Auto_parts_supplier_name))>0 
group by t6.Auto_parts_supplier_name,
         t6.Auto_parts_supplier_code, 
         t5.lossapprovalcomcode,t6.cooperationstatus

"




#1.3--在tmp_CLAIM_QUOTA_FACTORY添加外修费用成本率_分子_外修配件修复费用
query_3="
select 'ZHLP_0493'                               as Quota_Cd,             --指标代码
       '外修费用成本率_分子_外修配件修复费用'       as Quota_Cd_Nm,          --指标名称
       date_sub('${currenttime}',1)              as Stat_Dt,              --统计时间
       a.Sum_Loss_Aprv_Amt                       as Stat_Num_Amt,         --统计值(或金额)
       t.factoryname                             as Fac_NM,
       t.factorycode                             as Fac_Cd,
       t.comcode                                  as Org_Cd                --所属机构代码
       ,''                                       as Valid_Ind
 from  ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                     and a.Loss_Aprv_Ref_Amt is not null 
                     and a.Loss_Aprv_Ref_Amt<>0 
                   group by b.comcode,b.factoryname,b.factorycode) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值；
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by b.comcode ,b.factoryname,b.factorycode)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
"


#1.4--在tmp_CLAIM_QUOTA_FACTORY添加外修费用成本率_分母_外修配件参考价
query_4="
select 'ZHLP_0494'                                   as Quota_Cd,             --指标代码
       '外修费用成本率_分母_外修配件参考价'             as Quota_Cd_Nm,          --指标名称
       date_sub('${currenttime}',1)                  as Stat_Dt,              --统计时间
       a.Loss_Aprv_Ref_Amt                           as Stat_Num_Amt,         --统计值(或金额)
       t.factoryname                             as Fac_NM,
       t.factorycode                             as Fac_Cd,
       t.comcode                                      as Org_Cd                --所属机构代码
       ,''                                           as Valid_Ind
 from ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                     and a.Loss_Aprv_Ref_Amt is not null 
                     and a.Loss_Aprv_Ref_Amt<>0 
                   group by b.comcode,b.factoryname,b.factorycode) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值；
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by b.comcode,b.factoryname,b.factorycode)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
"


#1.5--在tmp_CLAIM_QUOTA_FACTORY添加外修减损金额
query_5="
select 'ZHLP_0495'                                  as Quota_Cd,             --指标代码
       '外修减损金额'                                as Quota_Cd_Nm,          --指标名称
       date_sub('${currenttime}',1)                 as Stat_Dt,              --统计时间
       a.Loss_Aprv_Ref_Amt- a.Sum_Loss_Aprv_Amt     as Stat_Num_Amt,         --统计值(或金额)
       t.factoryname                             as Fac_NM,
       t.factorycode                             as Fac_Cd,
       t.comcode                                     as Org_Cd                --所属机构代码
       ,''                                          as Valid_Ind
 from ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                     and a.Loss_Aprv_Ref_Amt is not null 
                     and a.Loss_Aprv_Ref_Amt<>0 
                   group by b.comcode,b.factoryname,b.factorycode) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                                b.comcode       as Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                b.factorycode   as Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值；
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by b.comcode,b.factoryname,b.factorycode)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
"



# 2.为tmp_CLAIM_QUOTA_FACTORY添加省市区,将数据保存至tmp_CLAIM_QUOTA_FACTORY_part
query_6="
select t1.Quota_Cd,
       t1.Quota_Cd_Nm,
       t1.Stat_Dt,
       t1.Stat_Num_Amt,
       t1.Fac_Nm ,
       t1.Fac_Cd ,
       t1.Valid_Ind,
       t1.Org_Cd ,
       t2.levl_1_cmpn_no ,
       t2.levl_2_cmpn_no ,
       t2.levl_3_cmpn_no ,
       t2.levl_4_cmpn_no ,
       t2.levl_5_cmpn_no ,
       t2.levl_6_cmpn_no ,
       t3.province_code,     --行政区_省代码
       t3.city_code,          --行政区_市代码
       t3.county_code ,             --行政区_区代码
       date_format(current_timestamp, 'yyyy-MM-dd HH:mm:ss') as crt_time,
       'I' as etl_stat_cd,
       '' as etl_sys_cd,
       'CLAIM_QUOTA_FACTORY.sh' as etl_job,
       '' as etl_src,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
       date_format(current_timestamp , 'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_zyy} t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.Org_Cd
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
"


#通过对比,发送D数据
query_7="
alter table ${tmp_table_send} drop if exists partition(part_zone='$sevendaysago'); 
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select t1.Quota_Cd           ,
       t1.Quota_Cd_Nm        ,
       t1.Stat_Dt            ,
       t1.Stat_Num_Amt       ,
       t1.Fac_Nm             ,
       t1.Fac_Cd             ,
       t1.Valid_Ind          ,
       t1.Org_Cd             ,
       t1.Org_No_1           ,
       t1.Org_No_2           ,
       t1.Org_No_3           ,
       t1.Org_No_4           ,
       t1.Org_No_5           ,
       t1.Org_No_6           ,
       t1.Prvc_Cd            ,
       t1.City_Cd            ,
       t1.Coty_Cd            ,
       t1.Crt_Dttm           ,
       'D' as Etl_Stat_Cd    ,
       t1.Etl_Sys_Cd         ,
       t1.Etl_Job            ,
       t1.Etl_Src            ,
       t1.Etl_Inst_Dttm      ,
       t1.Etl_Upd_Dttm       ,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table} t1
left join ${tmp_table_part}  t2 
  on nvl(t1.Quota_Cd,'') = nvl(t2.Quota_Cd,'') 
  and nvl(t1.Stat_Dt,'') = nvl(t2.Stat_Dt,'')
  and nvl(t1.Fac_Cd,'') = nvl(t2.Fac_Cd,'') 
  and nvl(t1.Fac_nm,'') = nvl(t2.Fac_nm,'') 
  and nvl(t1.Org_Cd,'') = nvl(t2.Org_Cd,'') 
where part_zone = '${part_zone}' and t2.Quota_Cd is null
union all 
select t1.Quota_Cd        ,
       t1.Quota_Cd_Nm     ,
       t1.Stat_Dt         ,
       t1.Stat_Num_Amt    ,
       t1.Fac_Nm          ,
       t1.Fac_Cd          ,
       t1.Valid_Ind       ,
       t1.Org_Cd          ,       
       t1.Org_No_1        ,
       t1.Org_No_2        ,
       t1.Org_No_3        ,
       t1.Org_No_4        ,
       t1.Org_No_5        ,
       t1.Org_No_6        ,
       t1.Prvc_Cd         ,
       t1.City_Cd         ,
       t1.Coty_Cd         ,
       t1.Crt_Dttm        ,
       t1.Etl_Stat_Cd     ,
       t1.Etl_Sys_Cd      ,
       t1.Etl_Job         ,
       t1.Etl_Src         ,
       t1.Etl_Inst_Dttm   ,
       t1.Etl_Upd_Dttm    ,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_part} t1 
"




#  指标数据插入分区表
query_8="
alter table ${table} drop if exists partition(part_zone='$sevendaysago'); 
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
select t1.Quota_Cd        ,
       t1.Quota_Cd_Nm     ,
       t1.Stat_Dt         ,
       t1.Stat_Num_Amt    ,
       t1.Fac_Nm          ,       
       t1.Fac_Cd          ,
       t1.Valid_Ind       ,       
       t1.Org_Cd          ,       
       t1.Org_No_1        ,       
       t1.Org_No_2        ,       
       t1.Org_No_3        ,       
       t1.Org_No_4        ,       
       t1.Org_No_5        ,       
       t1.Org_No_6        ,       
       t1.Prvc_Cd         ,       
       t1.City_Cd         ,         
       t1.Coty_Cd         ,         
       t1.Crt_Dttm        ,         
       t1.Etl_Stat_Cd     ,       
       t1.Etl_Sys_Cd      ,       
       t1.Etl_Job         ,       
       t1.Etl_Src         ,       
       t1.Etl_Inst_Dttm   ,       
       t1.Etl_Upd_Dttm    ,       
       t1.rowlock
from ${tmp_table_part} t1
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}


#装配QUERY到SP函数
Shlog "INFO" "query_1-添加品牌件金额占比_分子_品牌金额和"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-添加外修费用成本率_分子_外修配件修复费用"   ${logfile}
Insert_Append "${query_3}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-添加外修费用成本率_分母_外修配件参考价"   ${logfile}
Insert_Append "${query_4}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-添加外修减损金额"   ${logfile}
Insert_Append "${query_5}" "${tmp_table_zyy}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-添加省市区"   ${logfile}
Insert_Overwrite "${query_6}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-通过对比,发送D数据"   ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_8-指标数据插入分区表"   ${logfile}
Insert_Partition "${query_8}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_FACTORY" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"



##############
#数据处理完毕
##############
Shlog "INFO" "CLAIM_QUOTA_FACTORY.sh"   ${logfile}
Shlog "INFO" "智慧理赔风险与流程监控-业务类指标信息数据"   ${logfile}


Refresh_Table "${owner_2}" "${tmp_table_zyy}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

