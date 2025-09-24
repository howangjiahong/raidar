#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh
#脚本功能:      人伤反黄牛K项目-伤者口径
#编写人  :      chengyang
#编写日期:      2021-02-02
#修改记录:
# sh CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh -s 2020-02-03 -e 2020-02-04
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
table_tmp_1="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST_01"
tmp_table_part="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST_PART"
tmp_table_send="${owner_2}.TMP_CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST"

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

#【人伤反黄牛模型-触发任务数（触发口径）】 新模型触发规则
query_0_1="
drop table if exists ${owner_2}.tmp_claim_quota_model_person_injury_list_0;
create table ${owner_2}.tmp_claim_quota_model_person_injury_list_0 stored as parquet as 
select 
       prplpersonlossapproval.lossapprovalid,   --定损单号
       prpduser.username, --定损员姓名
       prpduser.mobile, --手机号码
       prplpersonlossapproval.lossapprovalcode, --定损员代码
       pp.registno, --报案号
       pp.itemid, --人伤标的
       pp.operatetimeforhis,
       prplperson.personname, --伤者姓名
       nvl(prplpersonlossapproval.verifyenddate,'') as verifyenddate,  --最终核损完成日期
       rulename as rulename,  --规则名称需拼接
       prplregist.comcode, --承保机构代码
       prplclaimlossitems.actuallicenseno, --实际车牌号
       case when pp.nodetype like '%wound%' then prplperson.sumnewreallossapprovalamount --**总定损金额(含提前结案)
            when pp.nodetype like '%appenw%'  then prplperson.sumnewreallossapprovalamount --**总定损金额(含提前结案)
            when pp.nodetype like '%perm%'  then prplperson.sumnewadiustcapamount --**总调解金额(含提前结案)
            when pp.nodetype like '%pert%'  and prplperson.sumnewesticlaimamount is not null and prplperson.sumnewesticlaimamount <> 0 then prplperson.sumnewesticlaimamount --**总预计赔偿金额(含提前结案)
            when pp.nodetype like '%pert%'  and (prplperson.sumnewesticlaimamount is null or prplperson.sumnewesticlaimamount = 0)  then prplperson.sumnewclaimamout --**总索赔金额(含提前结案)
            else 0 end as chufa_amt, --触发金额
       case when pp.nodetype like '%wound%' then 'wound'
            when pp.nodetype like '%appenw%'  then 'wound'
            when pp.nodetype like '%perm%'  then 'perm'
            when pp.nodetype like '%pert%'  then 'pert'
            else '' end as nodetype --触发节点
from  (select registno
             ,itemid
             ,operatetimeforhis
             ,concat_ws('',collect_set(nodetype)) as nodetype
             ,concat_ws('/',collect_set(rulename)) as rulename 
       from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_09
       group by registno,itemid,operatetimeforhis) pp  
 inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
    on pp.itemid = prplperson.itemid
 inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与涉案标的关联表
       on pp.itemid = prplclaimlossitems.itemid
 inner join ch_zjc.clmbusi_prplregist prplregist--案件基本信息表
    on prplregist.registno = pp.registno
   left join (select lossapprovalid,lossapprovalcode,verifyenddate,itemid from ch_zjc.clmbusi_prplpersonlossapproval where dml_type <> 'D') prplpersonlossapproval--人伤定核损任务主表
      on pp.itemid = prplpersonlossapproval.itemid    
   left join (select username,mobile,usercode from ch_zjc.clmbusi_prpduser where dml_type <> 'D') prpduser --员工代码表
      on prplpersonlossapproval.lossapprovalcode = prpduser.usercode
 where prplregist.dml_type<>'D'
   and prplperson.dml_type <> 'D'
"

#【人伤反黄牛模型-触发任务数（触发口径）】 老模型触发规则合并到新模型
query_1_1="
with table_a as (
select    
       prplpersonlossapproval.lossapprovalid,   --定损单号
       prpduser.username, --定损员姓名
       prpduser.mobile, --手机号码
       prplpersonlossapproval.lossapprovalcode, --定损员代码
       pp.regist_no, --报案号
       prplclaimlossitems.itemid, --人伤标的
       pp.Operaterhis_Dttm as operatetimeforhis,
       prplperson.personname, --伤者姓名
       prplpersonlossapproval.verifyenddate,  --最终核损完成日期
       concat_ws('\||',collect_set(pp.Rule_Nm)) as rulename,  --规则名称需拼接
       prplregist.comcode, --定损员所属机构代码
       prplclaimlossitems.actuallicenseno, --实际车牌号
       prplpersonlossapproval.sumlossapproval --总定损金额
 from  ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_05 pp  
 inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与涉案标的关联表
         on pp.itemid = prplclaimlossitems.itemid
 inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
         on prplclaimlossitems.itemid = prplperson.itemid
 inner join ch_zjc.clmbusi_prplregist prplregist--案件基本信息表
    on prplregist.registno = pp.regist_no
inner join ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
        on prplpersonlossapproval.itemid = prplclaimlossitems.itemid
inner join ch_zjc.clmbusi_prpduser prpduser 
        on prplpersonlossapproval.lossapprovalcode =  prpduser.usercode
 where prplregist.dml_type<>'D'
   and prplclaimlossitems.dml_type <> 'D'
   and prplperson.dml_type <> 'D'
   and prpduser.dml_type <> 'D'
 group by 
       prplpersonlossapproval.lossapprovalid,   --定损单号
       prpduser.username, --定损员姓名
       prpduser.mobile, --手机号码
       prplpersonlossapproval.lossapprovalcode, --定损员代码
       pp.regist_no, --报案号
       prplclaimlossitems.itemid, --人伤标的
       pp.Operaterhis_Dttm,
       prplperson.personname, --伤者姓名
       prplpersonlossapproval.verifyenddate,  --最终核损完成日期
       prplregist.comcode, --定损员所属机构代码
       prplclaimlossitems.actuallicenseno, --实际车牌号
       prplpersonlossapproval.sumlossapproval --总定损金额
)
select aa.lossapprovalid
      ,aa.username
      ,aa.mobile
      ,aa.lossapprovalcode
      ,aa.registno
      ,aa.itemid
      ,aa.operatetimeforhis
      ,aa.personname
      ,aa.verifyenddate
      ,aa.rulename
      ,aa.comcode
      ,aa.actuallicenseno
      ,aa.sumlossapproval as chufa_amt
      ,'rsds' as nodetype
 from (
       select a.regist_no as registno --报案号
             ,a.lossapprovalid --定损单id
             ,a.verifyenddate --最终核损完成日期
             ,a.lossapprovalcode --定损员代码
             ,a.username --定损员姓名
             ,a.comcode --承保机构
             ,a.operatetimeforhis
             ,a.personname
             ,a.mobile --手机号码
             ,a.actuallicenseno --实际车牌号
             ,b.sumlossapproval --总定损金额
             ,a.itemid --人伤标的
             ,a.rulename  --触发规则
       ,row_number() over(partition by a.itemid order by a.verifyenddate desc) rn --排序字段
       from table_a a
        inner join 
        (select itemid,
               sum(sumlossapproval) as sumlossapproval
          from table_a
         group by itemid) b
    on a.itemid = b.itemid
) aa
where aa.rn = 1
"
#人伤反黄牛触发金额,触发任务数
#报案号、触发金额、定损人员名称、定损人员工号、核损通过日期、伤者姓名、规则描述、电话号码（主键伤者） 
query_1="
select 
date_sub('${currenttime}',1)              as stat_dt
,a.registno                               as regist_no
,'ZHLP_0256'                              as quota_type
,a.chufa_amt                              as stat_num_amt 
,a.lossapprovalcode                       as emp_no
,a.username                               as emp_nm
,a.mobile                                 as emp_phone
,a.comcode                                as emp_org_no
,a.operatetimeforhis                      as aprv_ed_dt
,a.rulename                               as rules_desc
,a.personname                             as injured_nm
,a.itemid                                 as item_no
,a.actuallicenseno                        as license_no
from (
select aa.lossapprovalid,   --定损单号
       aa.username, --定损员姓名
       aa.mobile, --手机号码
       aa.lossapprovalcode, --定损员代码
       aa.registno, --报案号
       aa.itemid, --人伤标的
       aa.personname, --伤者姓名
       aa.operatetimeforhis,
       aa.verifyenddate,  --最终核损完成日期
       concat_ws('/',collect_set(aa.rulename)) as rulename,  --规则名称需拼接
       aa.comcode, --承保机构代码
       aa.chufa_amt, --触发金额 
       aa.actuallicenseno
       from(
           select lossapprovalid,   --定损单号
                  username, --定损员姓名
                  mobile, --手机号码
                  lossapprovalcode, --定损员代码
                  registno, --报案号
                  itemid, --人伤标的
                  operatetimeforhis,
                  personname, --伤者姓名
                  verifyenddate,  --最终核损完成日期
                  rulename,  --规则名称需拼接
                  comcode, --承保机构代码
                  chufa_amt, --触发金额 
                  actuallicenseno,
                  row_number() over(partition by itemid order by verifyenddate desc) rn --排序字段
           from ${owner_2}.tmp_claim_quota_model_person_injury_list_0
           )aa
 where aa.rn = 1
 group by 
       aa.lossapprovalid,   --定损单号
       aa.username, --定损员姓名
       aa.mobile, --手机号码
       aa.lossapprovalcode, --定损员代码
       aa.registno, --报案号
       aa.itemid, --人伤标的
       aa.operatetimeforhis,
       aa.personname, --伤者姓名
       aa.verifyenddate,  --最终核损完成日期
       aa.comcode, --承保机构代码
	   aa.chufa_amt, --触发金额 
	   aa.actuallicenseno
) a
"


#人伤K项目-K项目 触发任务数：
#清单字段：报案号、核损人员姓名、核损人员工号、核损通过日期、规则描述、伤者姓名、电话号码   
query_2="
select 
date_sub('${currenttime}',1)               as stat_dt
,a.registno                                as regist_no
,'ZHLP_0264'                               as quota_type
,0                                         as stat_num_amt 
,a.verify_emp_no                           as emp_no
,a.verify_emp_nm                           as emp_nm
,a.verify_emp_phone                        as emp_phone
,a.verify_emp_org_cd                          as emp_org_no
,a.verifyenddate                           as aprv_ed_dt
,concat_ws('/', collect_set(d.claimrisks)) as rules_desc
,a.injured_name                            as injured_nm
,a.item_no                                 as item_no
,''                                        as license_no
  from 
      (
        select verify_emp_org_cd
               ,item_no
               ,registno
               ,verifyenddate
               ,verify_emp_no
               ,verify_emp_nm
               ,verify_emp_phone
               ,injured_name
               ,license_no 
          from ( select verify_emp_org_cd
                        ,item_no
                        ,registno
                        ,verifyenddate
                        ,verify_emp_no
                        ,verify_emp_nm
                        ,verify_emp_phone
                        ,injured_name
                        ,license_no 
                        ,row_number() over(partition by item_no order by verifyenddate desc) rn 
                   from ${owner_1}.claim_person_loss_approval  
                  where verifyflag in ('1', '3')
                  --  and part_zone = '${part_zone}'
                ) zz
         where rn =1
      ) a 
inner join (select item_no
                   ,sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
              from ${owner_1}.claim_person_loss_approval
             where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
               and verifyflag in ('1', '3')
             --  and part_zone = '${part_zone}'
               group by item_no
            ) b
        on a.item_no = b.item_no
inner join ${owner_1}.claim_person_ktm_check_result_base_info c
        on a.item_no = c.Injured_Cd
 left join (select b.claimrisks
                   ,b.injuredcode 
              from ch_zjc.clmbusi_prplktmriskresulttrack b 
             where b.claimrisks is not null
               and b.claimrisks <> ''
               and b.dml_type <> 'D') d
       on a.item_no = d.injuredcode
    where b.sum_verify_amt > 3000
      and c.Chk_Result = 'true'
     -- and c.part_zone = '${part_zone}'
   group by a.registno
            ,a.verify_emp_no 
            ,a.verify_emp_nm 
            ,a.verify_emp_phone   
            ,a.verify_emp_org_cd  
            ,a.verifyenddate
            ,a.injured_name               
            ,a.item_no         
            ,a.license_no

   
"
#人伤K项目-K项目 检出任务数，检出金额
#清单字段：报案号、定损人员姓名、定损人员工号、核损通过日期、规则描述、伤者姓名、电话号码
query_3="
select 
date_sub('${currenttime}',1)                            as stat_dt
,a.registno                                             as regist_no
,'ZHLP_0269'                                            as quota_type
,a.max_sum_verify_amt-b.sum_verify_amt                  as stat_num_amt 
,a.verify_emp_no                                        as emp_no
,a.verify_emp_nm                                        as emp_nm
,a.verify_emp_phone                                     as emp_phone
,a.verify_emp_org_cd                                    as emp_org_no
,a.verifyenddate                                        as aprv_ed_dt
,concat_ws('/', collect_set(d.claimrisks))              as rules_desc
,a.injured_name                                         as injured_nm
,a.item_no                                              as item_no
,''                                                     as license_no      
from 
    (select t1.item_no
            ,t1.registno
            ,t1.verifyenddate
            ,t1.verify_emp_no
            ,t1.verify_emp_nm
            ,t1.verify_emp_phone  
            ,t1.verify_emp_org_cd 
            ,t1.injured_name  
            ,t1.license_no                    
            ,t1.max_sum_verify_amt            
       from (select item_no
                    ,registno
                    ,verifyenddate
                    ,verify_emp_no
                    ,verify_emp_nm
                    ,verify_emp_phone  
                    ,verify_emp_org_cd 
                    ,injured_name  
                    ,license_no                    
                    ,sum(max_sum_verify_amt) as max_sum_verify_amt
                    ,row_number() over(partition by item_no order by verifyenddate desc) rn 
               from ${owner_1}.claim_person_loss_approval
              where verifyflag in ('1', '3')
             --   and part_zone = '${part_zone}'
                group by item_no
                        ,registno
                        ,verifyenddate
                        ,verify_emp_no
                        ,verify_emp_nm
                        ,verify_emp_phone  
                        ,verify_emp_org_cd 
                        ,injured_name  
                        ,license_no 
            ) t1
      where rn =1
    ) a 
inner join (select item_no
                   ,sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
              from ${owner_1}.claim_person_loss_approval
             where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
               and verifyflag in ('1', '3')
             --  and part_zone = '${part_zone}'
          group by item_no
           ) b
       on a.item_no = b.item_no
    inner join (select Injured_Cd
                       ,Chk_Result
                 from ${owner_1}.claim_person_ktm_check_result_base_info 
                 --where part_zone = '${part_zone}'
               group by Injured_Cd,Chk_Result
                ) c
       on a.item_no = c.Injured_Cd
   left join (select b.claimrisks
                     ,b.injuredcode 
                from ch_zjc.clmbusi_prplktmriskresulttrack b
                where b.claimrisks is not null
                 and b.claimrisks <> ''
                 and b.dml_type <> 'D') d
      on a.item_no = d.injuredcode
    where b.sum_verify_amt > 3000
    and c.Chk_Result = 'true' 
    and a.max_sum_verify_amt-b.sum_verify_amt > 0
 group by  a.registno
           ,a.max_sum_verify_amt-b.sum_verify_amt
           ,a.verify_emp_no                  
           ,a.verify_emp_nm                  
           ,a.verify_emp_phone                    
           ,a.verify_emp_org_cd                   
           ,a.verifyenddate 
           ,a.injured_name              
           ,a.item_no         
           ,a.license_no

"  

# 指标数据插入分区临时表
query_4="
select  t1.stat_dt
       ,t1.regist_no
       ,t1.quota_type
       ,t1.stat_num_amt
       ,t1.emp_no
       ,t1.emp_nm
       ,t1.emp_phone
       ,t1.emp_org_no
       ,t1.aprv_ed_dt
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
       ,'CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh'             as Etl_Job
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
query_5="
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
      ,t1.aprv_ed_dt     
      ,t1.rules_desc     
      ,t1.injured_nm     
      ,t1.item_no        
      ,t1.license_no     
      ,t1.org_no_1       
      ,t1.org_no_2       
      ,t1.org_no_3       
      ,t1.org_no_4       
      ,t1.org_no_5       
      ,t1.org_no_6       
      ,t1.prvc_cd        
      ,t1.city_cd        
      ,t1.coty_cd        
      ,'D' as etl_stat_cd    
      ,t1.etl_sys_cd     
      ,t1.etl_job        
      ,t1.etl_src        
      ,t1.etl_inst_dttm  
      ,t1.etl_upd_dttm   
      ,t1.rowlock
from ${owner_2}.claim_quota_model_person_injury_list t1
left join ${owner_2}.tmp_claim_quota_model_person_injury_list_part t2
  on t1.stat_dt = t2.stat_dt
  and t1.quota_type = t2.quota_type
  and t1.item_no = t2.item_no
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
      ,t1.aprv_ed_dt     
      ,t1.rules_desc     
      ,t1.injured_nm     
      ,t1.item_no        
      ,t1.license_no     
      ,t1.org_no_1       
      ,t1.org_no_2       
      ,t1.org_no_3       
      ,t1.org_no_4       
      ,t1.org_no_5       
      ,t1.org_no_6       
      ,t1.prvc_cd        
      ,t1.city_cd        
      ,t1.coty_cd        
      ,t1.etl_stat_cd    
      ,t1.etl_sys_cd     
      ,t1.etl_job        
      ,t1.etl_src        
      ,t1.etl_inst_dttm  
      ,t1.etl_upd_dttm   
      ,t1.rowlock
from ${owner_2}.tmp_claim_quota_model_person_injury_list_part t1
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
    ,aprv_ed_dt     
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
from ${tmp_table_part}
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_0_1-人伤反黄牛清单数据 新模型触发规则"   ${logfile}
Insert_Partition "${query_0_1}" "${logfile}" "${table_tmp_1}"  "${source_para}"

Shlog "INFO" "query_1_1-人伤反黄牛清单数据 老模型触发规则合并到新模型"   ${logfile}
Merge_BySql "${owner_2}.tmp_claim_quota_model_person_injury_list_0" "${query_1_1} " "itemid"  "${logfile}"  "${source_para}" 


Shlog "INFO" "query_1"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

#Shlog "INFO" "query_2"   ${logfile}
#Insert_Append "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_3"   ${logfile}
#Insert_Append "${query_3}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_4}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_10"   ${logfile}
Insert_Partition "${query_10}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_PERSON_INJURY_LIST.sh"   ${logfile}
Shlog "INFO" "人伤反黄牛K项目-伤者口径"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


