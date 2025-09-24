#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh
#脚本功能:      人伤反嫁接清单
#编写人  :      hebinfeng
#编写日期:      2020-09-22
#修改记录:
# sh CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh -s 2020-09-17 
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

owner_1=${CH_ZYY_ZHLP}
owner_2=${CH_ZZT_ZHLP}

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_quota_model_rsfjj_list_1"
table_tmp_2="${owner_1}.tmp_claim_quota_model_rsfjj_list_2"
table_tmp_send="${owner_1}.tmp_claim_quota_model_rsfjj_list_send"
table="${owner_1}.claim_quota_model_rsfjj_list"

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
#【人伤反嫁接模型-触发任务数（触发口径）】 报案号和规则代码处理
query_1="
select distinct p.registno, prpdconfig.codecname
from (
select registno,rulecode_2 from (
select p.registno,rulecode
   from (select registno, --报案号
                replace (codetype,'\'','') as rulecode, --规则代码
                row_number() over(partition by registno order by operatetimeforhis desc) rn --排序字段
           from ch_zjc.clmbusi_prplreversegraftinfo --反嫁接风险因子信息表
          where score >= 810
            and dml_type <> 'D'
            and to_date(operatetimeforhis) = date_sub('${currenttime}',1)
            ) p
  where p.rn = 1
  ) a
lateral view explode(split(rulecode,',')) myTable as rulecode_2
) p
inner join ch_zjc.clmbusi_prpdconfig prpdconfig 
on p.rulecode_2 = prpdconfig.codetype
union
select distinct p.registno, prpdconfig.codecname
from (
select registno,rulecode_2 from (
select p1.registno,rulecode
   from (select registno, --报案号
                replace (tiggergraftfactors,'\'','') as rulecode, --规则代码
                row_number() over(partition by registno order by operatetimeforhis desc) nn --排序字段
           from ch_zjc.clmbusi_prplreversegraftruleinfo --自定义反嫁接规则集表
          where sumgraftrulescore >= 70
            and to_date(operatetimeforhis) = date_sub('${currenttime}',1)
            and dml_type <> 'D') p1
  where p1.nn = 1
  )a
lateral view explode(split(rulecode,',')) myTable as rulecode_2	
) p
inner join ch_zjc.clmbusi_prpdconfig prpdconfig 
on p.rulecode_2 = prpdconfig.codecode
where prpdconfig.dml_type <> 'D'
  and prpdconfig.codetype = 'COSTOMGRAFTFACTOR'
"

#【人伤反嫁接模型-触发任务数（触发口径）】 临时表
query_2_1="
select 
     date_sub('${currenttime}',1)           as statistic_time           -- '统计时间'
    ,a.registno                                                as registno                 -- '报案号'
    ,a.lossapprovalcode                                          as survey_user_code         -- '定损人代码'
    ,a.username                                          as survey_user_name         -- '定损人名称'
    ,a.verifyenddate                                           as verifyenddate            -- '核损通过日期'
    ,a.rulename                                     as warning_rule_name        -- '规则描述'
    ,a.personname                                            as injured_name             -- '伤者姓名'
    ,a.mobile                                              as mobile                  -- 手机号
    ,a.lossapprovalid                                   as lossapprovalid                  -- 定损单号
    ,'1'                                                       as quota_type               -- '指标分类'
    ,0                                                         as statistic_num 
    ,''                                                        as licenseno   
    ,c.company_no                                              as comcode                  -- '所属机构代码'
    ,c.levl_1_cmpn_no                                          as comcode1                 -- '地区代码'
    ,c.levl_2_cmpn_no                                          as comcode2                 -- '二级机构代码'
    ,c.levl_3_cmpn_no                                          as comcode3                 -- '三级机构代码'
    ,c.levl_4_cmpn_no                                          as comcode4                 -- '四级机构代码'
    ,c.levl_5_cmpn_no                                          as comcode5                 -- '五级机构代码'
    ,c.levl_6_cmpn_no                                          as comcode6                 -- '六级机构代码'
    ,d.province_code                                           as province_code            -- '行政区_省代码'
    ,d.city_code                                               as city_code                -- '行政区_市代码'
    ,d.county_code                                             as county_code              -- '行政区_区代码'
    ,''                                                        as etl_stat_cd              -- '数据状态代码'
    ,''                                                        as etl_sys_cd               -- '数据来源系统代码'
    ,''                                                        as etl_job                  -- 'Etl脚本名'
    ,''                                                        as etl_src                  -- '源表名'
    ,''                                                        as etl_inst_dttm            -- '记录插入时间'
    ,''                                                        as etl_upd_dttm             -- '数据更新时间'
from  
(
select 
     prplpersonlossapproval.lossapprovalid   --定损单号
    ,prplpersonlossapproval.registno --报案号
    ,prpduser.username --定损员姓名
    ,prplpersonlossapproval.lossapprovalcode --定损员代码
    ,prplpersonlossapproval.verifyenddate --最终核损完成日期
    ,prplpersonlossapproval.personname --伤者姓名
    ,concat_ws('/',collect_set(pp.codecname)) as rulename  --规则名称需拼接
    ,prpduser.comcode --定损员所属机构代码
    ,prpduser.mobile  --定损员手机号
    from 
    ${table_tmp_1} pp  
    inner join 
    (
        select 
            prplclaimlossitems.registno --报案号
            ,prplpersonlossapproval.lossapprovalid --定损单id
            ,prplpersonlossapproval.verifyenddate --最终核损完成日期
            ,prplpersonlossapproval.lossapprovalcode --定损员代码
            ,prplpersonlossapproval.verifyflag --核损标志
            ,prplperson.personname    --伤者姓名
        from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval --人伤定核损任务主表
        inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与涉案标的关联表
            on prplpersonlossapproval.itemid = prplclaimlossitems.itemid
        inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
            on prplclaimlossitems.itemid = prplperson.itemid
        where prplperson.dml_type<>'D'
        and prplpersonlossapproval.dml_type<>'D'
        and prplclaimlossitems.dml_type<>'D'
    ) prplpersonlossapproval --人伤定核损任务主表
    on pp.registno = prplpersonlossapproval.registno
    inner join ch_zjc.clmbusi_prpduser prpduser --员工代码表
    on prplpersonlossapproval.lossapprovalcode = prpduser.usercode
    where prpduser.dml_type<>'D'
    group by  
    prplpersonlossapproval.lossapprovalid   --定损单号             
    ,prplpersonlossapproval.registno --报案号                       
    ,prpduser.username --定损员姓名                                 
    ,prplpersonlossapproval.lossapprovalcode --定损员代码           
    ,prplpersonlossapproval.verifyenddate --最终核损完成日期        
    ,prplpersonlossapproval.personname --伤者姓名                   
    ,prpduser.comcode --定损员所属机构代码
    ,prpduser.mobile
)a
left join ${owner_1}.employee_company_structure_bussiness_A c
  on a.comcode = c.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg d
    on a.comcode = d.org_code 
"

#【人伤反嫁接模型-触发金额（触发口径）】清单
query_2_2="
select 
     date_sub('${currenttime}',1)                              as statistic_time           -- '统计时间'
    ,aa.registno                                               as registno                 -- '报案号'
    ,aa.lossapprovalcode                                       as survey_user_code         -- '定损人代码'
    ,aa.username                                               as survey_user_name         -- '定损人名称'
    ,aa.verifyenddate                                          as verifyenddate            -- '核损通过日期'
    ,aa.rulename                                               as warning_rule_name        -- '规则描述'
    ,''                                                        as injured_name             -- '伤者姓名'
    ,aa.mobile                                                 as mobile                  -- 手机号
    ,aa.lossapprovalid                                         as lossapprovalid                  -- 定损单号
    ,'2'                                                       as quota_type               -- '指标分类'
    ,aa.sumverifyloss                                          as statistic_num 
    ,aa.actuallicenseno                                        as licenseno       
    ,aa.comcode                                                as comcode                  -- '所属机构代码'
    ,c.levl_1_cmpn_no                                          as comcode1                 -- '地区代码'
    ,c.levl_2_cmpn_no                                          as comcode2                 -- '二级机构代码'
    ,c.levl_3_cmpn_no                                          as comcode3                 -- '三级机构代码'
    ,c.levl_4_cmpn_no                                          as comcode4                 -- '四级机构代码'
    ,c.levl_5_cmpn_no                                          as comcode5                 -- '五级机构代码'
    ,c.levl_6_cmpn_no                                          as comcode6                 -- '六级机构代码'
    ,d.province_code                                           as province_code            -- '行政区_省代码'
    ,d.city_code                                               as city_code                -- '行政区_市代码'
    ,d.county_code                                             as county_code              -- '行政区_区代码'
    ,''                                                        as etl_stat_cd              -- '数据状态代码'
    ,''                                                        as etl_sys_cd               -- '数据来源系统代码'
    ,''                                                        as etl_job                  -- 'Etl脚本名'
    ,''                                                        as etl_src                  -- '源表名'
    ,''                                                        as etl_inst_dttm            -- '记录插入时间'
    ,''                                                        as etl_upd_dttm             -- '数据更新时间'
from (
select a.registno --报案号
      ,a.lossapprovalid --定损单id
      ,a.verifyenddate --最终核损完成日期
      ,a.certa_usercode  as lossapprovalcode--定损员代码
      ,a.certa_username  as username--定损员姓名
      ,a.certa_comcode   as comcode--定损员所属机构代码
      ,a.certa_mobile    as mobile--手机号码
      ,a.license_no      as actuallicenseno--实际车牌号
      ,a.sum_verify_amt  as sumverifyloss--核损总金额
      ,concat_ws('/',collect_set(b.codecname)) as rulename --规则名称需拼接
from ${owner_2}.claim_person_loss_approval a 
  inner join    (select Regist_No as  registno ,Rule_Nm as codecname
      from ${owner_2}.claim_person_scalp_reverse_check_rule_base_info 
     where part_zone = ${part_zone} 
       and Etl_Src_Type = 'raf' 
          group by registno,codecname) b
     on a.registno = b.registno
  where a.part_zone = '${part_zone}'
  and a.verifyflag in ('1', '3') 
  and to_date(a.verifyenddate) = date_sub('${currenttime}',1)
  group by 
       a.registno --报案号
      ,a.lossapprovalid --定损单id
      ,a.verifyenddate --最终核损完成日期
      ,a.certa_usercode --定损员代码
      ,a.certa_username --定损员姓名
      ,a.certa_comcode --定损员所属机构代码
      ,a.certa_mobile --手机号码
      ,a.license_no --实际车牌号
      ,a.sum_verify_amt --核损总金额
) aa
left join ${owner_1}.employee_company_structure_bussiness_A c
  on aa.comcode = c.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg d
    on aa.comcode = d.org_code 
"

#【人伤反嫁接模型-触发任务数（触发口径）】 投递表
query_3="
alter table ${table_tmp_send} drop if exists partition(part_zone='$delete_part_zone');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.verifyenddate,
      t1.warning_rule_name,
      t1.injured_name,
      t1.mobile,
      t1.lossapprovalid,
      t1.quota_type,
      t1.statistic_num,
      t1.licenseno,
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
      'CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh' as etl_job,
      t1.etl_src,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select statistic_time,registno,survey_user_code,survey_user_name,verifyenddate,warning_rule_name
  ,injured_name,mobile,lossapprovalid,quota_type,statistic_num,licenseno,comcode,comcode1,comcode2
  ,comcode3,comcode4,comcode5,comcode6,province_code,city_code,county_code,etl_stat_cd,etl_sys_cd
  ,etl_job,etl_src,etl_inst_dttm,etl_upd_dttm,rowlock 
  from ${table}
  where part_zone = '${part_zone}'
) t1 
left join ${table_tmp_2} t2 
  on t1.registno = t2.registno 
  and t1.statistic_time = t2.statistic_time 
  and t1.lossapprovalid = t2.lossapprovalid 
  and t1.quota_type = t2.quota_type 
where t2.registno is null
union all 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.verifyenddate,
      t1.warning_rule_name,
      t1.injured_name,
      t1.mobile,
      t1.lossapprovalid,
      t1.quota_type,
      t1.statistic_num,
      t1.licenseno,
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
      'CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh' as etl_job,
      t1.etl_src,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
      concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_2} t1 
;

"

#【人伤反嫁接模型-触发任务数（触发口径）】 分区表
query_4="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     cast( statistic_time                                         as string)  as statistic_time           
    ,cast( registno                                               as string)  as registno                 
    ,cast( survey_user_code                                       as string)  as survey_user_code         
    ,cast( survey_user_name                                       as string)  as survey_user_name         
    ,cast( verifyenddate                                          as string)  as verifyenddate            
    ,substr(cast( warning_rule_name                              as string),1,800)  as warning_rule_name 
    ,cast( injured_name                                           as string)  as injured_name       
    ,cast( mobile                                                 as string)  as mobile             -- '手机号'      
    ,cast( lossapprovalid                                         as string)  as lossapprovalid    -- '定损单号'      
    ,cast( quota_type                                             as string)  as quota_type    
    ,statistic_num                                                            as statistic_num
    ,cast( licenseno                                              as string)  as licenseno	
    ,cast( comcode                                                as string)  as comcode                  
    ,cast( comcode1                                               as string)  as comcode1                 
    ,cast( comcode2                                               as string)  as comcode2                 
    ,cast( comcode3                                               as string)  as comcode3                 
    ,cast( comcode4                                               as string)  as comcode4                 
    ,cast( comcode5                                               as string)  as comcode5                 
    ,cast( comcode6                                               as string)  as comcode6                 
    ,cast( province_code                                          as string)  as province_code            
    ,cast( city_code                                              as string)  as city_code                
    ,cast( county_code                                            as string)  as county_code              
    ,cast( 'I'                                                    as string)  as etl_stat_cd              
    ,cast( ''                                                     as string)  as etl_sys_cd               
    ,cast( 'CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh'                      as string)  as etl_job                  -- 'Etl脚本名'
    ,cast( ''                                                     as string)  as etl_src                  
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm            
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm             
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_2}
;

"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}
#装配QUERY到SP函数
Shlog "INFO" "query_1-人伤反嫁接清单数据 报案号和规则代码处理"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2_1-人伤反嫁接触发任务清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_2_1}" "${table_tmp_2}" "${logfile}" "${source_para}"

#Shlog "INFO" "query_2_2-人伤反嫁接触发金额清单数据插入到临时表"   ${logfile}
#Insert_Append "${query_2_2}" "${table_tmp_2}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_3-人伤反嫁接清单数据插入投递表"   ${logfile}
#Insert_Partition "${query_3}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_4-人伤反嫁接清单数据插入分区表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
#KINIT_PARAM_S=$KINIT_PARAM
#Shlog "INFO" "发送数据到kafka"   ${logfile}
#Send_Json_Rowlock "CLAIM_QUOTA_MODEL_RSFJJ_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_RSFJJ_LIST.sh"   ${logfile}
Shlog "INFO" "人伤反嫁接清单"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


