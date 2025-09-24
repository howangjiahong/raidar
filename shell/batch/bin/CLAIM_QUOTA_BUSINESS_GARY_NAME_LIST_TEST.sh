#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_REPAIR_BRAND_LIST.sh
#脚本功能:      外修厂清单    2021-12-31 王玉龙逻辑修改，新增外修减损金额，外修费用成本率
#编写人  :      liyang
#编写日期:      2020-12-31 初次编写的日期   
#             外修减损金额 = Loss_Aprv_Ref_Amt- a.Sum_Loss_Aprv_Amt    
#             外修费用成本率 = Sum_Loss_Aprv_Amt/ Loss_Aprv_Ref_Amt  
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
table_list_tmp="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST"
table_tmp_send="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST_SEND"  
table="${owner_2}.CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST"

table_day_list_tmp="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST"
table_day_tmp_send="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST_SEND"  
table_day="${owner_2}.CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST"

table_factory_tmp="${owner_2}.TEMP_CLAIM_FACTORY_BASE"
table_factory_part="${owner_2}.TEMP_CLAIM_FACTORY_BASE_PART"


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
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################



#############################
# SQL语句赋值
#############################
#说明query功能
query="
create table if not exists ${table_factory_tmp}(
Quota_Cd            string,  --指标代码
Quota_Cd_Nm         string,  --指标名称 默认空值
Stat_Dt             string,  --统计时间 YYYY-MM-DD
Stat_Num_Amt        decimal(22,9),  --统计值(或金额)
Fac_Nm              string,  --厂商名称
Fac_Cd              string,  --厂商代码
Org_Cd              string  --所属机构代码
)
stored as parquet 
"


query_0="
create table if not exists ${table_list_tmp}(
 Stat_Dt                  string
,Quota_Type               string
,Garg_No                  string
,Garg_Nm                  string
,Loss_Aprv_Ref_Amt        double
,Sum_Loss_Aprv_Amt        double
,Org_No                   string
,Org_No_1                 string
,Org_No_2                 string
,Org_No_3                 string
,Org_No_4                 string
,Org_No_5                 string
,Org_No_6                 string
,Prvc_Cd                  string
,City_Cd                  string
,Coty_Cd                  string
,Etl_Stat_Cd              string
,Etl_Sys_Cd               string
,Etl_Job                  string
,Etl_Src                  string
,Etl_Inst_Dttm            string
,Etl_Upd_Dttm             string
,rowlock                  string
)
STORED AS PARQUET
"

query_00="
create table if not exists ${table_day_list_tmp}(
 Stat_Dt                  string
,Quota_Type               string
,Garg_No                  string
,Garg_Nm                  string
,Loss_Aprv_Ref_Amt        double
,Sum_Loss_Aprv_Amt        double
,Org_No                   string
,Org_No_1                 string
,Org_No_2                 string
,Org_No_3                 string
,Org_No_4                 string
,Org_No_5                 string
,Org_No_6                 string
,Prvc_Cd                  string
,City_Cd                  string
,Coty_Cd                  string
,Etl_Stat_Cd              string
,Etl_Sys_Cd               string
,Etl_Job                  string
,Etl_Src                  string
,Etl_Inst_Dttm            string
,Etl_Upd_Dttm             string
,rowlock                  string
)
STORED AS PARQUET
"
query_01="
create table if not exists ${table_factory_part}(
Quota_Cd            string,  --指标代码
Quota_Cd_Nm         string,  --指标名称 默认空值
Stat_Dt             string,  --统计时间 YYYY-MM-DD
Stat_Num_Amt        decimal(22,9),  --统计值(或金额)
Fac_Nm              string,  --厂商名称
Fac_Cd              string,  --厂商代码
Org_Cd              string,  --所属机构代码
Org_No_1            string,  --地区代码
Org_No_2            string,  --二级机构代码
Org_No_3            string,  --三级机构代码
Org_No_4            string,  --四级机构代码
Org_No_5            string,  --五级机构代码
Org_No_6            string,  --六级机构代码
Prvc_Cd             string,  --行政区_省代码
City_Cd             string,  --行政区_市代码
Coty_Cd             string,  --行政区_区代码
Crt_Dttm            string,  --创建时间 YYYY-MM-DD HH:MM:SS
Etl_Stat_Cd         string,  --数据状态代码 D:删除 U:更新 I:插入
Etl_Sys_Cd          string,  --数据来源系统代码
Etl_Job             string,  --Etl脚本名
Etl_Src             string,  --源表名
Etl_Inst_Dttm       string,  --记录插入时间 YYYY-MM-DD HH:MM:SS
Etl_Upd_Dttm        string,  --数据更新时间 YYYY-MM-DD HH:MM:SS
rowlock             string  --数据更新时间 YYYY-MM-DD HH:MM:SS
) stored as parquet
"

query_03="
select 'ZHLP_0493'                               as Quota_Cd,             --指标代码
       '外修费用成本率_分子_外修配件修复费用'       as Quota_Cd_Nm,          --指标名称
       date_sub('${currenttime}',1)              as Stat_Dt,              --统计时间
       a.Sum_Loss_Aprv_Amt                       as Stat_Num_Amt,         --统计值(或金额)
       t.factoryname                             as Fac_NM,
       t.factorycode                             as Fac_Cd,
       a.Org_No                                  as Org_Cd                --所属机构代码
 from  ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                a.Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                a.Extr_Garg_No                         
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
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                               a.Org_No,
                               b.factoryname   as Extr_Garg_Nm,
                               a.Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值；
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
"
query_04="
select 'ZHLP_0494'                                   as Quota_Cd,             --指标代码
       '外修费用成本率_分母_外修配件参考价'             as Quota_Cd_Nm,          --指标名称
       date_sub('${currenttime}',1)                  as Stat_Dt,              --统计时间
       a.Loss_Aprv_Ref_Amt                           as Stat_Num_Amt,         --统计值(或金额)
       t.factoryname                             as Fac_NM,
       t.factorycode                             as Fac_Cd,
       a.Org_No                                      as Org_Cd                --所属机构代码
 from ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                a.Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                a.Extr_Garg_No                         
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
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                               a.Org_No,
                               b.factoryname   as Extr_Garg_Nm,
                               a.Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)<'${currenttime}' --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值； 
                     and to_date(a.Aprv_Ed_Dttm)>=trunc(date_sub('${currenttime}',1),'YEAR')  --当年1月1日至今的累计数，若当天为1月1号，则统计前一年1月1日至12月31日的累计值；
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
"

query_05="
select t1.Quota_Cd,
       t1.Quota_Cd_Nm,
       t1.Stat_Dt,
       t1.Stat_Num_Amt,
       t1.Fac_Nm ,
       t1.Fac_Cd ,
       '',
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
from ${owner_2}.TEMP_CLAIM_FACTORY_BASE t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.Org_Cd
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no 
"


query_1="
select date_sub('${currenttime}',1)                                          as Stat_Dt                     ,  --统计时间
       'ZHLP_0500'                                                           as Quota_Type                  ,  --指标分类
       t.factorycode                                                         as Garg_No                     ,  --修理厂代码
       t.factoryname                                                         as Garg_Nm                     ,  --修理厂名称       
       case when factory.Quota_Cd='ZHLP_0494' then a.Loss_Aprv_Ref_Amt else end  as Loss_Aprv_Ref_Amt           ,  --外修减损金额
       case when factory.Quota_Cd='ZHLP_0493' then a.Sum_Loss_Aprv_Amt else end  as Sum_Loss_Aprv_Amt           ,  --外修费用成本率
       t.comcode                                                             as Org_No                      ,  --地区代码
       e.levl_1_cmpn_no                                                      as Org_No_1                    ,
       e.levl_2_cmpn_no                                                      as Org_No_2                    ,  --二级机构代码
       e.levl_3_cmpn_no                                                      as Org_No_3                    ,  --三级机构代码
       e.levl_4_cmpn_no                                                      as Org_No_4                    ,  --四级机构代码
       e.levl_5_cmpn_no                                                      as Org_No_5                    ,  --五级机构代码
       e.levl_6_cmpn_no                                                      as Org_No_6                    ,  --六级机构代码
       t.province                                                            as Prvc_Cd                     ,  --行政区_省代码
       t.city                                                                as City_Cd                     ,  --行政区_市代码
       t.District                                                            as Coty_Cd                     ,  --行政区_区代码
       'I'                                                                   as Etl_Stat_Cd                 ,  --数据状态代码
       ''                                                                    as Etl_Sys_Cd                  ,  --数据来源系统代码
       'CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.sh'                              as Etl_Job                     ,  --Etl脚本名
       '${owner_1}.CLAIM_REPAIR_REGION_INFO'                                 as Etl_Src                     ,  --源表名
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Inst_Dttm               ,  --记录插入时间
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Upd_Dttm                ,  --数据更新时间
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')           as rowlock
  from ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join ${table_factory_part} factory
       on t.factorycode = factory.Fac_Cd
left join ${owner_2}.dt_damage_t_pub_policy_region_cfg f   -- ch_zyy_zhlp.dt_damage_t_pub_policy_region_cfg
       on t.province = f.province_code
      and t.city=f.city_code
      and t.District = f.county_code
left join ${owner_2}.employee_company_structure_bussiness_A e
       on f.org_code = e.company_no 

 "


# 数据插入分区表   投递表
query_2="
alter table ${table_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone = '${part_zone}')
select 
       t1.Stat_Dt
      ,t1.Quota_Type
      ,t1.Garg_No
      ,t1.Garg_Nm
      ,t1.Loss_Aprv_Ref_Amt
      ,t1.Sum_Loss_Aprv_Amt
      ,t1.Org_No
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
          ,Loss_Aprv_Ref_Amt
          ,Sum_Loss_Aprv_Amt
          ,Org_No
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
   ,t1.Loss_Aprv_Ref_Amt
   ,t1.Sum_Loss_Aprv_Amt
   ,t1.Org_No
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
query_3="
alter table ${table} drop if exists partition(part_zone='${part_zone}');
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone = '${part_zone}')
select 
   Stat_Dt
   ,Quota_Type
   ,Garg_No
   ,Garg_Nm
   ,Loss_Aprv_Ref_Amt
   ,Sum_Loss_Aprv_Amt
   ,Org_No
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

#############################################day###########################################################

query_4="
select date_sub('${currenttime}',1)                                          as Stat_Dt                     ,  --统计时间
       'ZHLP_0500'                                                           as Quota_Type                  ,  --指标分类
       t.factorycode                                                         as Garg_No                     ,  --修理厂代码
       t.factoryname                                                         as Garg_Nm                     ,  --修理厂名称       
       a.Loss_Aprv_Ref_Amt                                                   as Loss_Aprv_Ref_Amt           ,  --外修减损金额
       a.Sum_Loss_Aprv_Amt                                                   as Sum_Loss_Aprv_Amt           ,  --外修费用成本率
       t.comcode                                                             as Org_No                      ,  --地区代码
       e.levl_1_cmpn_no                                                      as Org_No_1                    ,  --一级机构代码
       e.levl_2_cmpn_no                                                      as Org_No_2                    ,  --二级机构代码
       e.levl_3_cmpn_no                                                      as Org_No_3                    ,  --三级机构代码
       e.levl_4_cmpn_no                                                      as Org_No_4                    ,  --四级机构代码
       e.levl_5_cmpn_no                                                      as Org_No_5                    ,  --五级机构代码
       e.levl_6_cmpn_no                                                      as Org_No_6                    ,  --六级机构代码
       t.province                                                            as Prvc_Cd                     ,  --行政区_省代码
       t.city                                                                as City_Cd                     ,  --行政区_市代码
       t.District                                                            as Coty_Cd                     ,  --行政区_区代码
       'I'                                                                   as Etl_Stat_Cd                 ,  --数据状态代码
       ''                                                                    as Etl_Sys_Cd                  ,  --数据来源系统代码
       'CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.sh'                          as Etl_Job                     ,  --Etl脚本名
       '${owner_1}.CLAIM_REPAIR_REGION_INFO'                                 as Etl_Src                     ,  --源表名
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Inst_Dttm               ,  --记录插入时间
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Upd_Dttm                ,  --数据更新时间
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')           as rowlock
  from ${owner_1}.CLAIM_REPAIR_REGION_INFO_01  t
left join (
       select t1.Extr_Garg_No,
              t1.Extr_Garg_Nm,
              t1.Org_No,
              t2.Loss_Aprv_Ref_Amt,
              t1.Sum_Loss_Aprv_Amt
              from (select sum(a.Sum_Loss_Aprv_Amt) as Sum_Loss_Aprv_Amt,                 
                                a.Org_No,
                                b.factoryname   as Extr_Garg_Nm,
                                a.Extr_Garg_No                         
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode
                   where to_date(a.Aprv_Ed_Dttm)=date_sub('${currenttime}',1) 
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No) t1
              inner join 
                   (select sum(a.Loss_Aprv_Ref_Amt) as Loss_Aprv_Ref_Amt,
                               a.Org_No,
                               b.factoryname   as Extr_Garg_Nm,
                               a.Extr_Garg_No              
                    from ${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO a
                    left join ${owner_1}.CLAIM_REPAIR_REGION_INFO_01 b 
                      on a.Extr_Garg_No = b.factorycode  
                   where to_date(a.Aprv_Ed_Dttm)=date_sub('${currenttime}',1) 
                     and a.Loss_Aprv_Way in ('1','5')   --定损方式: 1,部分损失 2,协议全损  4,全损  5,包干修复
                     and nvl(a.Case_Type_Cd,'') not in ('0','1','3')    --案件状态：0,注销 1,拒赔 3,零结案
                     and a.Repair_Status_Cd in ('9','11')   --维修状态： 9：送货成功-外修成功  11：返工成功-外修成功
                   group by a.Org_No,b.factoryname,a.Extr_Garg_No)  t2
              on t1.Org_No=t2.Org_No
              and t1.Extr_Garg_Nm = t2.Extr_Garg_Nm
              and t1.Extr_Garg_No = t2.Extr_Garg_No
            ) a
       on a.Extr_Garg_No = t.factorycode 
left join ${owner_2}.dt_damage_t_pub_policy_region_cfg f   -- ch_zyy_zhlp.dt_damage_t_pub_policy_region_cfg
       on t.province = f.province_code
      and t.city=f.city_code
      and t.District = f.county_code
left join ${owner_2}.employee_company_structure_bussiness_A e
       on f.org_code = e.company_no 
 "



# 数据插入分区表   投递表
query_5="
alter table ${table_day_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_day_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_day_tmp_send} partition(part_zone = '${part_zone}')
select 
       t1.Stat_Dt
      ,t1.Quota_Type
      ,t1.Garg_No
      ,t1.Garg_Nm
      ,t1.Loss_Aprv_Ref_Amt
      ,t1.Sum_Loss_Aprv_Amt
      ,t1.Org_No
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
          ,Loss_Aprv_Ref_Amt
          ,Sum_Loss_Aprv_Amt
          ,Org_No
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
  from ${table_day} 
  where part_zone = '${part_zone}'
) t1 
left join ${table_day_list_tmp} t2 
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
   ,t1.Loss_Aprv_Ref_Amt
   ,t1.Sum_Loss_Aprv_Amt
   ,t1.Org_No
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
from ${table_day_list_tmp} t1 
"
query_6="
alter table ${table_day} drop if exists partition(part_zone='${part_zone}');
alter table ${table_day} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_day} partition(part_zone = '${part_zone}')
select 
   Stat_Dt
   ,Quota_Type
   ,Garg_No
   ,Garg_Nm
   ,Loss_Aprv_Ref_Amt
   ,Sum_Loss_Aprv_Amt
   ,Org_No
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
from ${table_day_list_tmp}
"











#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

Shlog "INFO" "query-创建临时表"   ${logfile}
Insert_Partition "${query}" "${logfile}" " " "${source_para}"

Shlog "INFO" "query-创建临时表"   ${logfile}
Insert_Partition "${query_01}" "${logfile}" " " "${source_para}"


Shlog "INFO" "query_03-添加外修费用成本率_分子_外修配件修复费用"   ${logfile}
Insert_Overwrite "${query_03}" "${table_factory_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-添加外修费用成本率_分母_外修配件参考价"   ${logfile}
Insert_Append "${query_04}" "${table_factory_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-添加省市区"   ${logfile}
Insert_Overwrite "${query_05}" "${table_factory_part}" "${logfile}" "${source_para}"


#装配QUERY到SP函数
Shlog "INFO" "query_1-外修厂清单(年)写入临时表"   ${logfile}
Insert_Append    "${query_1}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-数据插入投递表"  ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table_tmp_send}"  "${source_para}"

Shlog "INFO" "query_3-数据插入分区表"  ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table}"  "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_QUOTA_BUSINESS_GARY_NAME_LIST.sh"   ${logfile}
Shlog "INFO" "外修厂清单(年)"   ${logfile}

Refresh_Table "${owner_2}" "${table}" "${logfile}"

#####################################程序运行###################################
# Shlog "INFO" "query_00-创建临时表"   ${logfile}
# Insert_Partition "${query_00}" "${logfile}" " " "${source_para}"

# Shlog "INFO" "query_1-外修厂清单(天)写入临时表"   ${logfile}
# Insert_Append    "${query_4}" "${table_day_list_tmp}" "${logfile}" "${source_para}"

# Shlog "INFO" "query_2-数据插入投递表"  ${logfile}
# Insert_Partition "${query_5}" "${logfile}" "${table_day_tmp_send}"  "${source_para}"

# Shlog "INFO" "query_3-数据插入分区表"  ${logfile}
# Insert_Partition "${query_6}" "${logfile}" "${table_day}"  "${source_para}"


# #发送数据到kafka#加载认证配置
# KINIT_PARAM_S=$KINIT_PARAM
# Shlog "INFO" "发送数据到kafka"   ${logfile}
# Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

# Shlog "INFO" "CLAIM_QUOTA_BUSINESS_GARY_NAME_DAY_LIST.sh"   ${logfile}
# Shlog "INFO" "外修厂清单(天)"   ${logfile}

# Refresh_Table "${owner_2}" "${table_day}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################



