#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_LIST.sh
#脚本功能:      车物件均、可修复件更换比、责任指数、件均工时 清单
#编写人  :      chengyang
#编写日期:      2020-09-17 初次编写的日期           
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
table_tmp_numer="${owner_2}.TMP_VEHICLE_ITEMS_NUMER_1"
table_tmp_deno="${owner_2}.TMP_VEHICLE_ITEMS_DENO_1"
table_list_tmp="${owner_2}.TMP_CLAIM_QUOTA_BUSINESS_LIST_01"
table_tmp_send="${owner_2}.tmp_CLAIM_QUOTA_BUSINESS_LIST_send"
table="${owner_2}.CLAIM_QUOTA_BUSINESS_LIST"

#############################
# 输出日志
# 日志路径： eg:..../bigdata_zhlp/zhlp/log/20190420/Develope_Templatel.12345.log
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

# 创建临时表
query_0="
drop table if exists ${owner_2}.tmp_claim_quota_business_list_300_current;
create table ${owner_2}.tmp_claim_quota_business_list_300_current as
select itemid from (
          select itemid,sum(sumverifyloss) as sumverifyloss
            from ${owner_1}.claim_car_loss_approval t
           where t.verifyflag in ('1', '3') -- 核损标志
             and to_date(t.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY')
             and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
           group by itemid
     ) a where sumverifyloss > 300
"

#车物件均（分子计算)
query_1="
select 
    ''                  as statistic_time, 
     sum(statistic_num)  as statistic_num,
     comcode             as  comcode,
     usercode            as usercode,
     username            as username
 from
    (select 
           '' as statistic_time,
           sum(sumverifyloss) as statistic_num,
           t.certa_comcode as comcode,
           t.certa_usercode as usercode,
           t.certa_username as username
      from ${owner_1}.claim_car_loss_approval t
	  inner join ${owner_2}.tmp_claim_quota_business_list_300_current b
	          on t.itemid = b.itemid
     where t.verifyflag in ('1', '3')
       and to_date(t.verifyenddate) >= trunc('${currenttime}','YYYY') and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
     group by t.certa_comcode,t.certa_usercode,t.certa_username
    ) a 
 group by comcode,usercode,username
 "
#车物件均（分母计算)
query_2="
select 
     ''                  as statistic_time, 
     sum(statistic_num)  as statistic_num,
     comcode             as  comcode,
     usercode            as usercode,
     username            as username
  from 	 
    (
    select 
          ''         as statistic_time
          ,count(1) as statistic_num
          ,t.certa_comcode as comcode
          ,t.certa_usercode as usercode
          ,t.certa_username as username
      from ${owner_1}.claim_car_loss_approval t
	  inner join ${owner_2}.tmp_claim_quota_business_list_300_current b
	          on t.itemid = b.itemid
     where t.verifyflag in ('1','3')
       and to_date(t.verifyenddate) >= trunc('${currenttime}','YYYY') and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
     group by t.certa_comcode,t.certa_usercode,t.certa_username) a
  group by comcode,usercode,username
"
#车物件均清单统计
query_3="
select 
      date_sub('${currenttime}',1)                                  as statistic_time,
      a.usercode                                                    as survey_user_code,
      a.username                                                    as survey_user_name,
      'ZHLP_0169'                                                   as quota_code,
      a.statistic_num/b.statistic_num                               as statistic_num,
      a.comcode                                                     as comcode,
      c.levl_1_cmpn_no                                              as comcode1,     
      c.levl_2_cmpn_no                                              as comcode2,     
      c.levl_3_cmpn_no                                              as comcode3,     
      c.levl_4_cmpn_no                                              as comcode4,     
      c.levl_5_cmpn_no                                              as comcode5,     
      c.levl_6_cmpn_no                                              as comcode6,     
      d.province_code                                               as province_code,
      d.city_code                                                   as city_code,    
      d.county_code                                                 as county_code,  
      'I'                                                           as etl_stat_cd,
      ''                                                            as etl_sys_cd,
      'CLAIM_QUOTA_BUSINESS_LIST.sh'                                as etl_job,
      ''                                                            as etl_src,
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')          as etl_inst_dttm, 
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')          as etl_upd_dttm  
from ${table_tmp_numer} a 
   inner join ${table_tmp_deno} b
         on a.usercode = b.usercode
        and a.comcode = b.comcode
   left join ${owner_2}.employee_company_structure_bussiness_A c
      on a.comcode = c.company_no 
   left join ${owner_2}.dt_t_pub_policy_region_cfg d
         on a.comcode = d.org_code
"
#件均工时清单统计
query_4="
select 
      date_sub('${currenttime}',1)                          as statistic_time,
      a.usercode                                            as survey_user_code,
      a.username                                            as survey_user_name,
      'ZHLP_0172'                                           as quota_code,
      a.statistic_num/B.statistic_num                       as statistic_num,
      a.comcode                                             as comcode,
      c.levl_1_cmpn_no                                      as comcode1,     
      c.levl_2_cmpn_no                                      as comcode2,     
      c.levl_3_cmpn_no                                      as comcode3,     
      c.levl_4_cmpn_no                                      as comcode4,     
      c.levl_5_cmpn_no                                      as comcode5,     
      c.levl_6_cmpn_no                                      as comcode6,     
      d.province_code                                       as province_code,
      d.city_code                                           as city_code,    
      d.county_code                                         as county_code,  
      'I'                                                   as etl_stat_cd,
      ''                                                    as etl_sys_cd,
      'CLAIM_QUOTA_BUSINESS_LIST.sh'                        as etl_job,
      ''                                                    as etl_src,
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as etl_inst_dttm, 
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as etl_upd_dttm 
   from 
      (select 
             sum(nvl(summanhourfee,0))-sum(nvl(summaterialfee,0)) as statistic_num
            ,t.certa_comcode           as comcode
            ,t.certa_usercode          as usercode
            ,t.certa_username          as username
        from ${owner_1}.claim_car_loss_approval t
       where summanhourfee > 0
         and t.verifyflag in ('1', '3')
         and to_date(t.verifyenddate) >= trunc('${currenttime}','YYYY') and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
     --    and t.part_zone = '${part_zone}'
       group by t.certa_comcode,t.certa_usercode,t.certa_username) a                                 --件均工时--分子
   inner join 
     (select
            count(1)                  as statistic_num
           ,t.certa_comcode           as comcode
           ,t.certa_usercode          as usercode
           ,t.certa_username          as username
       from ${owner_1}.claim_car_loss_approval t
      where summanhourfee > 0
        and t.verifyflag in ('1','3')
        and to_date(t.verifyenddate) >= trunc('${currenttime}','YYYY') and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
      --  and t.part_zone = '${part_zone}'
      group by t.certa_comcode,t.certa_usercode,t.certa_username) b                               --件均工时--分母
         on a.usercode = b.usercode
        and a.comcode = b.comcode
   left join ${owner_2}.employee_company_structure_bussiness_A c
      on a.comcode = c.company_no 
   left join ${owner_2}.dt_t_pub_policy_region_cfg d
         on a.comcode = d.org_code
"
#--责任指数 清单
query_5="
select 
      date_sub('${currenttime}',1)                          as statistic_time,
      a.usercode                                            as survey_user_code,
      a.username                                            as survey_user_name,
      'ZHLP_0171'                                           as quota_code,
      a.statistic_num/B.statistic_num                       as statistic_num,
      a.comcode                                             as comcode,
      c.levl_1_cmpn_no                                      as comcode1,     
      c.levl_2_cmpn_no                                      as comcode2,     
      c.levl_3_cmpn_no                                      as comcode3,     
      c.levl_4_cmpn_no                                      as comcode4,     
      c.levl_5_cmpn_no                                      as comcode5,     
      c.levl_6_cmpn_no                                      as comcode6,     
      d.province_code                                       as province_code,
      d.city_code                                           as city_code,    
      d.county_code                                         as county_code,  
      'I'                                                   as etl_stat_cd,
      ''                                                    as etl_sys_cd,
      'CLAIM_QUOTA_BUSINESS_LIST.sh'                        as etl_job,
      ''                                                    as etl_src,
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as etl_inst_dttm, 
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as etl_upd_dttm 
   from 
      (select 
             sum(sumdutypaid)             as statistic_num
            ,check_comcode               as comcode
            ,checkercode                  as usercode
            ,checkername                  as username
        from ${owner_1}.claim_claimno_base_info 
       where to_date(endcasedate) >= trunc('${currenttime}','YYYY') and to_date(endcasedate) <= date_sub('${currenttime}',1)
         and recase_status = '0'
         and itemid_flag = '1'
         and damageflag = 'BI'
         and responsibility_index > 10000
     --    and part_zone = '${part_zone}'
       group by check_comcode,checkercode,checkername) a
   inner join 
     (select 
            sum(responsibility_index)    as statistic_num
           ,check_comcode               as comcode
           ,checkercode                  as usercode
           ,checkername                  as username
       from ${owner_1}.claim_claimno_base_info t
       where to_date(endcasedate) >= trunc('${currenttime}','YYYY') and to_date(endcasedate) <= date_sub('${currenttime}',1) 
        and recase_status = '0'
        and itemid_flag = '1'
        and damageflag = 'BI'
        and responsibility_index > 10000
    --    and part_zone = '${part_zone}'
      group by check_comcode,checkercode,checkername) b 
         on a.usercode = b.usercode
        and a.comcode = b.comcode
   left join ${owner_2}.employee_company_structure_bussiness_A c
      on a.comcode = c.company_no 
   left join ${owner_2}.dt_t_pub_policy_region_cfg d
         on a.comcode = d.org_code
"
#可修复件更换比
query_6="
select
      date_sub('${currenttime}',1)                              as statistic_time,
      a.usercode                                                          as survey_user_code,
      a.username                                                          as survey_user_name,
      'ZHLP_0065'                                                         as quota_code,
      a.target_value                                                      as statistic_num,
      c.company_no                                                        as comcode,
      c.levl_1_cmpn_no                                                    as comcode1,               
      c.levl_2_cmpn_no                                                    as comcode2,               
      c.levl_3_cmpn_no                                                    as comcode3,               
      c.levl_4_cmpn_no                                                    as comcode4,               
      c.levl_5_cmpn_no                                                    as comcode5,               
      c.levl_6_cmpn_no                                                    as comcode6,               
      d.province_code                                                     as province_code,          
      d.city_code                                                         as city_code,              
      d.county_code                                                       as county_code,            
      'I'                                                                 as etl_stat_cd,
      ''                                                                  as etl_sys_cd,
      'CLAIM_QUOTA_BUSINESS_LIST.sh'                                      as etl_job,
      ''                                                                  as etl_src,
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                as etl_inst_dttm, 
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                as etl_upd_dttm 
  from  (select 
         a.target_value,
         a.usercode,
         b.username,
         b.comcode
        from ${owner_2}.dt_dim_targetdata_load a
        inner join ch_zjc.clmbusi_prpduser b
          on a.usercode = b.usercode
        where substr(a.datadate,1,6) in 
              (select max(substr(datadate,1,6)) as datamount 
                  from ${owner_2}.dt_dim_targetdata_load 
                   where target_code='ZHLP_0065') 
             and target_code='ZHLP_0065'
      ) a
  inner join ch_zjc.clmbusi_prpduser prpduser
        on a.usercode = prpduser.usercode
   left join ${owner_2}.employee_company_structure_bussiness_A c
      on prpduser.comcode = c.company_no 
   left join ${owner_2}.dt_t_pub_policy_region_cfg d
         on prpduser.comcode = d.org_code
"

#可修复件更换率
query_9="
select
      date_sub('${currenttime}',1)                                        as statistic_time,
      a.lossapprovalcode                                                  as survey_user_code,
      a.username                                                          as survey_user_name,
      'ZHLP_0226'                                                         as quota_code,
      a.kxf_rate                                                          as statistic_num,
      c.company_no                                                        as comcode,
      c.levl_1_cmpn_no                                                    as comcode1,               
      c.levl_2_cmpn_no                                                    as comcode2,               
      c.levl_3_cmpn_no                                                    as comcode3,               
      c.levl_4_cmpn_no                                                    as comcode4,               
      c.levl_5_cmpn_no                                                    as comcode5,               
      c.levl_6_cmpn_no                                                    as comcode6,               
      d.province_code                                                     as province_code,          
      d.city_code                                                         as city_code,              
      d.county_code                                                       as county_code,            
      'I'                                                                 as etl_stat_cd,
      ''                                                                  as etl_sys_cd,
      'CLAIM_QUOTA_BUSINESS_LIST.sh'                                      as etl_job,
      ''                                                                  as etl_src,
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                as etl_inst_dttm, 
      date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                as etl_upd_dttm 
from (select 
       t.lossapprovalcode, --定损人员代码
       t.username, --定损人员姓名
       t.comcode, --定损人员归属机构
       count(t.kxf_component) / (count(t.kxf_component) + count(t.gs_carrepair)) as kxf_rate --可修复配件更换率
      from ${owner_1}.claim_prpl_car_repair t
      where to_date(t.verifyenddate) >= trunc('${currenttime}','YYYY') and to_date(t.verifyenddate) <= date_sub('${currenttime}',1)
     -- and part_zone = '${part_zone}' 
      group by t.lossapprovalcode, t.username, t.comcode) a 
   left join ${owner_2}.employee_company_structure_bussiness_A c
      on a.comcode = c.company_no 
   left join ${owner_2}.dt_t_pub_policy_region_cfg d
         on a.comcode = d.org_code
"

# 数据插入分区表
query_7="
alter table ${table_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone = '${part_zone}')
select 
      t1.statistic_time,
      t1.survey_user_code,
       t1.survey_user_name,
       t1.quota_code,
       t1.statistic_num,
       t1.comcode,
       t1.comcode1,
       t1.comcode2,
       t1.comcode3,
       t1.comcode4,
       t1.comcode5,
       t1.comcode6,
       t1.province_code,     --行政区_省代码
       t1.city_code,          --行政区_市代码
       t1.county_code ,             --行政区_区代码
       'D' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select statistic_time,survey_user_code,survey_user_name,quota_code,statistic_num
  ,comcode,comcode1,comcode2,comcode3,comcode4,comcode5,comcode6,province_code,city_code
  ,county_code,etl_stat_cd,etl_sys_cd,etl_job,etl_src,etl_inst_dttm,etl_upd_dttm,rowlock 
  from ${table} 
  where part_zone = '${part_zone}'
) t1 
left join ${table_list_tmp} t2 
  on t1.quota_code = t2.quota_code 
  and t1.statistic_time = t2.statistic_time 
  and t1.comcode = t2.comcode 
  and t1.survey_user_code = t2.survey_user_code 
where t2.quota_code is null
union all 
select 
      t1.statistic_time,
      t1.survey_user_code,
       t1.survey_user_name,
       t1.quota_code,
       t1.statistic_num,
       t1.comcode,
       t1.comcode1,
       t1.comcode2,
       t1.comcode3,
       t1.comcode4,
       t1.comcode5,
       t1.comcode6,
       t1.province_code,     --行政区_省代码
       t1.city_code,          --行政区_市代码
       t1.county_code ,             --行政区_区代码
       'I' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_list_tmp} t1 
"
query_8="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone = '${part_zone}')
select statistic_time,
       survey_user_code,
       survey_user_name,
       quota_code,
       statistic_num,
       comcode,
       comcode1,           
       comcode2,           
       comcode3,           
       comcode4,           
       comcode5,           
       comcode6,           
       province_code,      
       city_code,          
       county_code,        
       etl_stat_cd,
       etl_sys_cd,
       etl_job,
       etl_src,
       etl_inst_dttm, 
       etl_upd_dttm ,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock 
from ${table_list_tmp};
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-车物件均（分子计算)"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_numer}" "${logfile}" "${source_para}"
Shlog "INFO" "query_2-车物件均（分母计算)"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_deno}" "${logfile}" "${source_para}"
Shlog "INFO" "query_3-车物件均清单统计"   ${logfile}
Insert_Overwrite "${query_3}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-件均工时清单统计"   ${logfile}
Insert_Append "${query_4}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-责任指数 清单"   ${logfile}
Insert_Append "${query_5}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-可修复件更换比 清单"   ${logfile}
Insert_Append "${query_6}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_9-可修复件更换率 清单"   ${logfile}
Insert_Append "${query_9}" "${table_list_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-数据插入投递表"   ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_8-数据插入分区表"   ${logfile}
Insert_Partition "${query_8}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_QUOTA_BUSINESS_LIST.sh"   ${logfile}
Shlog "INFO" "车物件均、可修复件更换比、责任指数、件均工时 清单"   ${logfile}

Refresh_Table "${owner_2}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

