#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh
#脚本功能:      品牌案件清单
#编写人  :      wz
#编写日期:      2021-02-02
#修改记录:      2021-05-28 修改配件商逻辑
# sh CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh -s 2021-02-03 -e 2021-02-04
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

part_zone=${v_end_date//-/}
currenttime=${v_end_date}
sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`
v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_BRDPART_LIST"

tmp_table_send="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_BRDPART_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_BUSINESS_BRDPART_LIST"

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

#
query_1="
select  date_sub('${currenttime}',1)                 as Stat_Dt          --统计时间
        ,'ZHLP_0476'                                  as Quota_Type       --指标分类
        ,t1.regist_no                                 as Regist_No        --报案号
        ,t1.Loss_Aprv_No                              as loss_aprv_no     --定损单号
        ,t1.Veh_Kind_Cd                               as Veh_Kind_Cd      --车辆类型
        ,t1.all_money_sum                             as Stat_Num_Amt     --统计值(或金额)
        ,t2.brand_money_sum                           as Brand_Part_Amt   --品牌件金额
        ,t3.ori_factory_money_sum                     as Ori_Part_Amt     --原厂价
        ,t2.brand_money_sum/t1.all_money_sum          as Brand_Part_Rt    --品牌件占比
        ,''                                           as Emp_No           --员工工号
        ,t1.username                                  as Emp_Nm           --员工姓名
        ,''                                           as Emp_Phone        --员工电话
        ,t1.Emp_Org_No                                as Emp_Org_No       --员工归属机构代码
        ,t1.actuallicenseno                           as license_no       --车牌号
        ,t1.Auto_parts_supplier_name                  as Fac_Nm           --厂商名称       -- 新增
        ,t1.Auto_parts_supplier_code                  as Fac_Cd           --厂商代码       -- 新增
        ,t5.directbuy                                 as Direct_Buy_Amt   --核损通过直供配件金额 -- 新增
        ,t4.upperlimitprice                           as Amt_4S           --4S价金额             -- 新增
        ,t5.directbuy/t4.upperlimitprice              as Direct_Buy_Rt    --直供指数=核损通过直供配件金额/4S价金额   
        ,employee_company.levl_1_cmpn_no                                       as Org_No_1         --地区代码
        ,employee_company.levl_2_cmpn_no                                       as Org_No_2         --二级机构代码
        ,employee_company.levl_3_cmpn_no                                       as Org_No_3         --三级机构代码
        ,employee_company.levl_4_cmpn_no                                       as Org_No_4         --四级机构代码
        ,employee_company.levl_5_cmpn_no                                       as Org_No_5         --五级机构代码
        ,employee_company.levl_6_cmpn_no                                       as Org_No_6         --六级机构代码
        ,t_pub_policy_region_cfg.province_code                                 as Prvc_Cd          --行政区_省代码
        ,t_pub_policy_region_cfg.city_code                                     as City_Cd          --行政区_市代码
        ,t_pub_policy_region_cfg.county_code                                   as Coty_Cd          --行政区_区代码
        ,'I'                                                                   as Etl_Stat_Cd      --数据状态代码
        ,''                                                                    as Etl_Sys_Cd       --数据来源系统代码
        ,'CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh'                                as Etl_Job          --Etl脚本名
        ,'${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO'                 as Etl_Src          --源表名
        ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Inst_Dttm    --记录插入时间
        ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Upd_Dttm      --数据更新时间
        ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')           as rowlock        

  from (
        
        select c.regist_no 
               ,c.Loss_Aprv_No
               ,sum(c.Sum_Loss_Apprv_Amt)   as all_money_sum
               ,c.Veh_Kind_Cd
               ,c.username
               ,c.actuallicenseno
               ,c.Emp_Org_No
               ,c.Auto_parts_supplier_code
               ,c.Auto_parts_supplier_name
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
                        where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                        --  and a.part_zone='${part_zone}'
                          and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)     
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
                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)) b
                               on trim(a.Inquiry_No) = trim(b.inquiryno)
                              and trim(a.partstandardcode) = trim(b.partstandardcode)
                              and trim(a.partstandard) = trim(b.partstandard) 
                            where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                              -- and a.part_zone='${part_zone}'
                                 
                               and not exists (select 1 from (  select a.systemcompcode       
                                                                 from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                            left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                                   on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                                  and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                                  and trim(a.partstandard) = trim(b.partstandard) 
                                                                where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                                                 -- and a.part_zone='${part_zone}'
                                                                  and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)         
                                                                  and b.ispick = '1'                                                       
                                                               ) b 
                                                         where a.systemcompcode = b.systemcompcode )  -- lm_tmp_zg_result_sep_01
                                
                        ) b 
                    on  a.systemcompcode = b.systemcompcode
                      where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)                                    
                       -- and a.part_zone='${part_zone}'      
                  ) t1
              left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
                     on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c
               group  by  c.regist_no 
                          ,c.Loss_Aprv_No    
                          ,c.Veh_Kind_Cd
                         ,c.username
                         ,c.actuallicenseno
                         ,c.Emp_Org_No
                         ,c.Auto_parts_supplier_code
                         ,c.Auto_parts_supplier_name
                
        )  t1    --品牌件占比【分母】，直供金额也同此值

left join ( select c.regist_no  
                   ,c.Loss_Aprv_No
                   ,sum(c.Sum_Loss_Apprv_Amt)   as brand_money_sum 
                   ,c.Veh_Kind_Cd
                   ,c.username
                   ,c.actuallicenseno
                   ,c.Emp_Org_No
                   ,c.Auto_parts_supplier_code
                   ,c.Auto_parts_supplier_name
              from  (select t1.regist_no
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
                              where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                               -- and a.part_zone='${part_zone}'
                                and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)     
                                and b.ispick = '1' and a.Chg_Part_Price_Plan in ('0','2','4','5')
   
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
                                           where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)) b
                         
                         
                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                       and trim(a.partstandard) = trim(b.partstandard) 
                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                    --    and a.part_zone='${part_zone}'
                                         
                                        and not exists (select 1 from (  select a.systemcompcode       
                                                                          from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                                     left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                                            on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                                           and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                                           and trim(a.partstandard) = trim(b.partstandard) 
                                                                         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                                     --  and a.part_zone='${part_zone}'
                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)         
                                                       and b.ispick = '1' 
                                                       and a.Chg_Part_Price_Plan in ('0','2','4','5')
                                                    ) b 
                                              where a.systemcompcode = b.systemcompcode )  -- lm_tmp_zg_result_sep_01
                                      and  a.Chg_Part_Price_Plan in ('0','2','4','5')   
                ) b 
         on  a.systemcompcode = b.systemcompcode
          where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
          --   and a.part_zone='${part_zone}'         
         ) t1
   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
       group by c.regist_no  
                ,c.Loss_Aprv_No
                ,c.Veh_Kind_Cd
                ,c.username
                ,c.actuallicenseno
                ,c.Emp_Org_No
                ,c.Auto_parts_supplier_code
                ,c.Auto_parts_supplier_name
                
           ) t2      --品牌件占比【分子】
       on  t1.Veh_Kind_Cd = t2.Veh_Kind_Cd
      and  t1.Emp_Org_No = t2.Emp_Org_No 
      and  t1.Loss_Aprv_No = t2.Loss_Aprv_No
      and  t1.Auto_parts_supplier_code = t2.Auto_parts_supplier_code  
      and  t1.Auto_parts_supplier_name = t2.Auto_parts_supplier_name
left join  (select c.regist_no  
                   ,c.Loss_Aprv_No
                   ,sum(c.Sum_Loss_Apprv_Amt)  as ori_factory_money_sum
                   ,c.Veh_Kind_Cd
                   ,c.username
                   ,c.actuallicenseno
                   ,c.Emp_Org_No
                   ,c.Auto_parts_supplier_code
                   ,c.Auto_parts_supplier_name
              from  (select t1.regist_no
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
                               where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                             --    and a.part_zone='${part_zone}'
                                 and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)   
                                 and b.ispick = '1' 
                                 and a.Chg_Part_Price_Plan in ('1','3')
    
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
                                         where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)) b             
                                  on trim(a.Inquiry_No) = trim(b.inquiryno)
                                 and trim(a.partstandardcode) = trim(b.partstandardcode)
                                 and trim(a.partstandard) = trim(b.partstandard) 

                               where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                               --  and a.part_zone='${part_zone}'
                                 and not exists (select 1 from (  select a.systemcompcode       
                                                                    from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                               left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                                      on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                                     and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                                     and trim(a.partstandard) = trim(b.partstandard) 
                                                                   where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                                                 --   and a.part_zone='${part_zone}'                                                      
                                                                    and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)                                                                      
                                                                     and b.ispick = '1'  and a.Chg_Part_Price_Plan in ('1','3')
                                                                     
                                                                     
                                                                     ) b where a.systemcompcode = b.systemcompcode
                                                )  -- lm_tmp_zg_result_sep_01
                                  and a.Chg_Part_Price_Plan in ('1','3')              
                           ) b 
                       on  a.systemcompcode = b.systemcompcode 
                       where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                      --   and a.part_zone='${part_zone}'  
                       ) t1
                 left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
                        on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c 
               group by  c.regist_no  
                         ,c.Loss_Aprv_No 
                         ,c.Veh_Kind_Cd
                         ,c.username
                         ,c.actuallicenseno
                         ,c.Emp_Org_No
                         ,c.Auto_parts_supplier_code
                         ,c.Auto_parts_supplier_name                         
                        
            ) t3                                       --原厂件金额
        on  t1.Veh_Kind_Cd = t3.Veh_Kind_Cd
       and  t1.Emp_Org_No = t3.Emp_Org_No 
       and  t1.Loss_Aprv_No = t3.Loss_Aprv_No
       and  t1.Auto_parts_supplier_code = t3.Auto_parts_supplier_code  
      and  t1.Auto_parts_supplier_name = t3.Auto_parts_supplier_name
       and  t1.regist_no = t3.regist_no 
             
left join ( select  c.regist_no  
                   ,c.Loss_Aprv_No
                   ,sum(c.Sum_Loss_Apprv_Amt)  as upperlimitprice
                   ,c.Veh_Kind_Cd
                   ,c.username
                   ,c.actuallicenseno
                   ,c.Emp_Org_No
                   ,c.Auto_parts_supplier_code
                   ,c.Auto_parts_supplier_name
              from  (select t1.regist_no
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
                              where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                              --  and a.part_zone='${part_zone}'
                                and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)     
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
                                        where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)) b
                                    on trim(a.Inquiry_No) = trim(b.inquiryno)
                                   and trim(a.partstandardcode) = trim(b.partstandardcode)
                                   and trim(a.partstandard) = trim(b.partstandard)
                                               
                                 where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                  -- and a.part_zone='${part_zone}'                       
                                   and not exists (select 1 from (  select a.systemcompcode       
                                                                      from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                                 left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                                        on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                                       and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                                       and trim(a.partstandard) = trim(b.partstandard) 
                                                                     where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                                                     --  and a.part_zone='${part_zone}'
                                                                       and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)         
                                                                       and b.ispick = '1' and a.Safe_4s_Amt <> 0 ) b where a.systemcompcode = b.systemcompcode
                                                  )  -- lm_tmp_zg_result_sep_01
                                   and a.Safe_4s_Amt <> 0               
                             ) b 
                         on  a.systemcompcode = b.systemcompcode 
                         where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                        --   and a.part_zone='${part_zone}'  
                         ) t1
                   left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
                          on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c
              group by  c.regist_no  
                        ,c.Loss_Aprv_No
                        ,c.Veh_Kind_Cd
                        ,c.username
                        ,c.actuallicenseno
                        ,c.Emp_Org_No
                        ,c.Auto_parts_supplier_code
                        ,c.Auto_parts_supplier_name                        
                              
           ) t4   -- 直供指数【分母】
        on  t1.Veh_Kind_Cd = t4.Veh_Kind_Cd
      and  t1.Emp_Org_No = t4.Emp_Org_No 
      and  t1.Loss_Aprv_No = t4.Loss_Aprv_No
       and  t1.Auto_parts_supplier_code = t4.Auto_parts_supplier_code  
      and  t1.Auto_parts_supplier_name = t4.Auto_parts_supplier_name
      and  t1.regist_no = t4.regist_no 
    left join (select c.regist_no  
                       ,c.Loss_Aprv_No
                       ,sum(c.Sum_Loss_Apprv_Amt)  as directbuy
                       ,c.Veh_Kind_Cd
                       ,c.username
                       ,c.actuallicenseno
                       ,c.Emp_Org_No
                       ,c.Auto_parts_supplier_code
                       ,c.Auto_parts_supplier_name
                 from (select t1.regist_no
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
                                where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                 -- and a.part_zone='${part_zone}'
                                  and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)     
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
                                      where to_date(inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)) b 
                                   on trim(a.Inquiry_No) = trim(b.inquiryno)
                                  and trim(a.partstandardcode) = trim(b.partstandardcode)
                                  and trim(a.partstandard) = trim(b.partstandard)
                                                 
                                where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                               --   and a.part_zone='${part_zone}'                       
                                  and not exists (select 1 from (  select a.systemcompcode       
                                                                     from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO a
                                                                left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 b
                                                                       on trim(a.Inquiry_No) = trim(b.inquiryno)
                                                                      and trim(a.partstandardcode) = trim(b.partstandardcode)
                                                                      and trim(a.partstandard) = trim(b.partstandard) 
                                                                    where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                                                                     -- and a.part_zone='${part_zone}'
                                                                      and to_date(b.inputtime) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)         
                                                                      and b.ispick = '1' and a.Safe_4s_Amt <> 0) b where a.systemcompcode = b.systemcompcode
                                                 )  -- lm_tmp_zg_result_sep_01
                                  and a.Safe_4s_Amt <> 0               
                            ) b 
                        on  a.systemcompcode = b.systemcompcode 
                      where to_date(a.Aprv_Ed_Dttm) between trunc(date_sub('${currenttime}',1),'MM') and date_sub('${currenttime}',1)  
                      --  and a.part_zone='${part_zone}' 
                        ) t1
                  left join ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO t2
                         on locate(trim(t1.typename),trim(t2.Auto_parts_supplier_name))>0 ) c
                  group by  c.regist_no  
                            ,c.Loss_Aprv_No
                            ,c.Veh_Kind_Cd
                            ,c.username
                            ,c.actuallicenseno
                            ,c.Emp_Org_No
                            ,c.Auto_parts_supplier_code
                            ,c.Auto_parts_supplier_name  
              ) t5        -- 直供指数【分子】
           on  t1.Veh_Kind_Cd = t5.Veh_Kind_Cd
          and  t1.Emp_Org_No = t5.Emp_Org_No 
          and  t1.Loss_Aprv_No = t5.Loss_Aprv_No
          and  t1.Auto_parts_supplier_code = t5.Auto_parts_supplier_code  
          and  t1.Auto_parts_supplier_name = t5.Auto_parts_supplier_name
          and  t1.regist_no = t5.regist_no 
  left join ${owner_2}.employee_company_structure_bussiness_A employee_company
   on  employee_company.company_no=t1.Emp_Org_No
 left join ${owner_2}.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
   on employee_company.company_no = t_pub_policy_region_cfg.org_code 
"

#指标数据插入投递表
query_2="
alter table ${tmp_table_send} drop if exists partition(part_zone='$sevendaysago'); 
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Regist_No              ,
       t1.Loss_aprv_no           ,       /*2021-03-10,淼姐需求变更 */
       t1.Veh_Kind_Cd            ,
       t1.Stat_Num_Amt           ,
       t1.Brand_Part_Amt         ,
       t1.Ori_Part_Amt           ,
       t1.Brand_Part_Rt          ,
       t1.Emp_No                 ,
       t1.Emp_Nm                 ,
       t1.Emp_Phone              ,
       t1.Emp_Org_No             ,
       t1.License_No             ,        /*2021-03-10,淼姐需求变更 */
       t1.Fac_Nm                 ,
       t1.Fac_Cd                 ,
       t1.Direct_Buy_Amt         ,
       t1.Amt_4S                 ,
       t1.Direct_Buy_Rt          ,
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       'D' as Etl_Stat_Cd        ,    
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table} t1
left join ${table_tmp_1} t2
  on t1.Regist_No = t2.Regist_No
  and t1.Veh_Kind_Cd = t2.Veh_Kind_Cd
  and t1.Quota_Type = t2.Quota_Type
  and t1.Stat_Dt = t2.Stat_Dt
  and t1.License_No = t2.License_No
  and t1.Loss_aprv_no = t2.Loss_aprv_no 
where t1.part_zone = '${part_zone}' 
and t2.Quota_Type is null
union all
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Regist_No              ,
       t1.Loss_aprv_no           ,
       t1.Veh_Kind_Cd            ,
       t1.Stat_Num_Amt           ,
       t1.Brand_Part_Amt         ,
       t1.Ori_Part_Amt           ,
       t1.Brand_Part_Rt          ,
       t1.Emp_No                 ,
       t1.Emp_Nm                 ,
       t1.Emp_Phone              ,
       t1.Emp_Org_No             ,
       t1.License_No             ,        /*2021-03-10,淼姐需求变更 */
       t1.Fac_Nm                 ,
       t1.Fac_Cd                 ,
       t1.Direct_Buy_Amt         ,
       t1.Amt_4S                 ,
       t1.Direct_Buy_Rt          ,
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       t1.Etl_Stat_Cd            ,    
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table_tmp_1} t1
;
"

#  结果表
query_3="
alter table ${table} drop if exists partition(part_zone='$sevendaysago'); 
alter table ${table} add if not exists partition(part_zone='$part_zone');
insert overwrite table ${table} partition(part_zone='$part_zone')
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Regist_No              ,
       t1.Loss_aprv_no           ,        /*2021-03-10,淼姐需求变更 */
       t1.Veh_Kind_Cd            ,
       t1.Stat_Num_Amt           ,
       t1.Brand_Part_Amt         ,
       t1.Ori_Part_Amt           ,
       t1.Brand_Part_Rt          ,
       t1.Emp_No                 ,
       t1.Emp_Nm                 ,
       t1.Emp_Phone              ,
       t1.Emp_Org_No             ,
       t1.License_No             ,        /*2021-03-10,淼姐需求变更 */
       t1.Fac_Nm                 ,
       t1.Fac_Cd                 ,
       t1.Direct_Buy_Amt         ,
       t1.Amt_4S                 ,
       t1.Direct_Buy_Rt          ,
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       t1.Etl_Stat_Cd            ,
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table_tmp_1} t1

"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_3"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_BRDPART_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_BUSINESS_BRDPART_LIST.sh"   ${logfile}
Shlog "INFO" "品牌案件清单"   ${logfile}

Refresh_Table "${owner_2}" "${table_tmp_1}" "${logfile}"
Refresh_Table "${owner_2}" "${tmp_table_send}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


