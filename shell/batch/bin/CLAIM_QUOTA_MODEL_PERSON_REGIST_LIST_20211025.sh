#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh
#脚本功能:      人伤反黄牛K项目-报案口径
#编写人  :      chengyang
#编写日期:      2021-02-02
#修改记录:
# sh CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh -s 2020-02-03 -e 2020-02-04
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

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST_01"
tmp_table_part="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST_PART"
tmp_table_send="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST"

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

#人伤反黄牛-模型检出-检出金额
#清单字段：报案号、检出金额、审核人员名称、审核人员工号、审核通过日期、规则名称、电话号码（主键报案号）
query_1="
select 
date_sub('${currenttime}',1)              as stat_dt      
,a.Regist_No                               as regist_no    
,'ZHLP_0258'                              as quota_type   
,a.Reduce_Amt                             as stat_num_amt 
,a.Uw_Cd                                  as emp_no       
,a.Uw_Nm                                  as emp_nm       
,a.Uw_Phone                               as emp_phone    
,a.Policy_Org_No                          as emp_org_no   
,a.Create_Dttm                            as create_dttm  
,a.End_Dttm                               as end_dttm     
,concat_ws('/', collect_set(b.Rule_Nm))  as rules_desc   
,''                                       as injured_nm   
,''                                       as item_no      
,''                                       as license_no   
from                                        
    (select Regist_No
            ,Reduce_Amt
            ,Policy_Org_No
            ,Uw_Nm
            ,Uw_Cd
            ,Uw_Phone
            ,Create_Dttm
            ,End_Dttm 
      from (
            select Regist_No
                   ,Reduce_Amt
                   ,Policy_Org_No
                   ,Uw_Nm
                   ,Uw_Cd
                   ,Uw_Phone
                   ,Create_Dttm
                   ,End_Dttm
                   ,row_number() over(partition by Regist_No order by End_Dttm desc) rn --排序字段
              from ${owner_1}.claim_task_reduce_compendate_base_info
             where to_date(End_Dttm) <= date_sub('${currenttime}',1) --降赔审核通过日期  
           ) aa 
       where aa.rn = 1
     ) a
inner join(select regist_no from (
                 select registno as regist_no
                 from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反嫁接反黄牛预测结果表
                 where  (risklevel = '1' and  stage like 'fhn%' and flag = '2') 
                     or (risklevel = 'H' and rulename like '%FKS%' and flag = '1')
                 union
                 select regist_no
                 from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --反嫁接风险因子信息表
                 where Etl_Src_Type = 'af' and Etl_Src_Cd ='2' and ishighrisk ='1'
                 )aa  group by regist_no
          ) c 
        on a.Regist_No = c.Regist_No
inner join (
         select a.Regist_No --报案号
               ,a.Rule_Nm --规则名称
          from ${owner_1}.claim_person_scalp_reverse_check_rule_base_info a
           where a.Etl_Src_Cd = '2' --数据来源标识 1.反嫁接风险因子信息表 2.反黄牛介入后规则集
             and a.ishighrisk = '1' 
          and a.Etl_Src_Type = 'af'
          union 
          select registno as regist_no
                 ,rulename as Rule_Nm
            from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02
            where risklevel = 'H' and rulename like '%FKS%' and flag = '1'
          union 
           select registno as regist_no
                 ,'此人伤为黄牛介入高风险案件，黄牛介入概率>60%，请注意代理人资格审查和信息录入。' as Rule_Nm
            from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02
            where risklevel = '1' and  stage like 'fhn%' and flag = '2'
          ) b
         on a.Regist_No = b.Regist_No
    group by  a.Regist_No
              ,a.Reduce_Amt 
              ,a.Uw_Cd  
              ,a.Uw_Nm  
              ,a.Uw_Phone    
              ,a.Policy_Org_No   
              ,a.Create_Dttm
              ,a.End_Dttm   

"

# 指标数据插入分区临时表
query_2="
select  t1.stat_dt     
       ,t1.regist_no   
       ,t1.quota_type  
       ,t1.stat_num_amt
       ,t1.emp_no      
       ,t1.emp_nm      
       ,t1.emp_phone   
       ,t1.emp_org_no  
       ,t1.create_dttm 
       ,t1.end_dttm    
       ,t1.rules_desc  
       ,t1.injured_nm  
       ,t1.item_no     
       ,t1.license_no  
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
       ,'CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh'             as Etl_Job
       ,''                                    as Etl_Src
       ,date_format(current_timestamp
                     ,'yyyy-MM-dd HH:mm:ss')  as Etl_Inst_Dttm
       ,date_format(current_timestamp 
                     ,'yyyy-MM-dd HH:mm:ss')  as Etl_Upd_Dttm
       ,concat(unix_timestamp('${currenttime}'
                     ,'yyyy-MM-dd'),'000')    as rowlock
from ${table_tmp_1} t1 
left join ${owner_2}.employee_company_structure_bussiness_A t2
  on t2.company_no=t1.emp_org_no
left join ${owner_2}.dt_t_pub_policy_region_cfg t3 
  on t3.org_code=t2.company_no
"

#指标数据插入投递表
query_3="
alter table ${tmp_table_send} drop if exists partition(part_zone='$delete_part_zone');
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select
       t1.stat_dt         
      ,t1.regist_no       
      ,t1.quota_type      
      ,t1.stat_num_amt    
      ,t1.emp_no          
      ,t1.emp_nm          
      ,t1.emp_phone       
      ,t1.emp_org_no      
      ,t1.create_dttm     
      ,t1.end_dttm        
      ,t1.rules_desc      
      ,t1.injured_nm      
      ,t1.item_no         
      ,t1.license_no      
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
from ${owner_2}.claim_quota_model_person_regist_list t1
left join ${owner_2}.tmp_claim_quota_model_person_regist_list_part t2
  on t1.stat_dt = t2.stat_dt
  and t1.quota_type = t2.quota_type
  and t1.Regist_No = t2.Regist_No
where part_zone = '${part_zone}' and t2.quota_type is null
union all
select
       t1.stat_dt         
      ,t1.regist_no       
      ,t1.quota_type      
      ,t1.stat_num_amt    
      ,t1.emp_no          
      ,t1.emp_nm          
      ,t1.emp_phone       
      ,t1.emp_org_no      
      ,t1.create_dttm     
      ,t1.end_dttm        
      ,t1.rules_desc      
      ,t1.injured_nm      
      ,t1.item_no         
      ,t1.license_no      
      ,t1.Org_No_1        
      ,t1.Org_No_2        
      ,t1.Org_No_3        
      ,t1.Org_No_4        
      ,t1.Org_No_5        
      ,t1.Org_No_6        
      ,t1.Prvc_Cd         
      ,t1.City_Cd         
      ,t1.Coty_Cd         
      ,t1.Etl_Stat_Cd     
      ,t1.Etl_Sys_Cd      
      ,t1.Etl_Job         
      ,t1.Etl_Src         
      ,t1.Etl_Inst_Dttm   
      ,t1.Etl_Upd_Dttm    
      ,t1.rowlock  
from ${owner_2}.tmp_claim_quota_model_person_regist_list_part t1
"

#  结果表
query_10="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     stat_dt                         
    ,regist_no      
    ,quota_type     
    ,stat_num_amt   
    ,emp_no         
    ,emp_nm         
    ,emp_phone      
    ,emp_org_no     
    ,create_dttm    
    ,end_dttm       
    ,rules_desc     
    ,injured_nm     
    ,item_no
    ,license_no   
    ,org_no_1       
    ,org_no_2       
    ,org_no_3       
    ,org_no_4       
    ,org_no_5       
    ,org_no_6       
    ,prvc_cd        
    ,city_cd        
    ,coty_cd     
    ,etl_stat_cd   
    ,etl_sys_cd    
    ,etl_job       
    ,etl_src       
    ,etl_inst_dttm 
    ,etl_upd_dttm  
    ,rowlock
from ${owner_2}.tmp_claim_quota_model_person_regist_list_part
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_10"   ${logfile}
Insert_Partition "${query_10}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_PERSON_REGIST_LIST.sh"   ${logfile}
Shlog "INFO" "人伤反黄牛K项目-伤者口径"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


