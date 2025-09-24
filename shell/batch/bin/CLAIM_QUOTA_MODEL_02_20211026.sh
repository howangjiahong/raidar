#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_02.sh
#脚本功能:      模型类指标信息
#编写人  :      developers_name chengyang
#编写日期:      2020-09-21 初次编写的日期           
#修改记录:                  
###############################################################################

#############################传入参数判断及取值#################################
#get information
run_info="$@"
sh_name=`echo $0|xargs basename`
sevendaysago=`date +%Y%m%d -d '-7 days'`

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
table_zyy_tmp="${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_01"
tmp_table_part="${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_part"
tmp_table_send="${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_send"
table="${owner_2}.CLAIM_QUOTA_MODEL_02"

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
#v_year_first=`get_year_first $v_beg_date`   ##年初
##v_month_first_lstm=`get_lastmonth_first $v_beg_date` ##上月初
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
#v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
##v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################
    
#############################
# SQL语句赋值
#############################
#说明query功能

#人伤 伤残指数 分子
#人伤 伤残指数 分目
#人伤 伤残指数 分子（同年）
#人伤 伤残指数 分目（同年）
query_1="
select 'ZHLP_0251'                              as Quota_Cd,
       ''                                       as Quota_Cd_Nm,
       date_sub('${currenttime}',1)             as Stat_Dt,
       sum(cast(a.maimed_num as decimal(22,9))) as Stat_Num_Amt,
       a.certa_comcode                          as Org_Cd,
       current_timestamp                        as Crt_Dttm
  from ${owner_1}.claim_person_loss_approval a
   where injury_dt_ind = '1' 
 --  and a.part_zone = '${part_zone}'
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(a.verifyenddate) <= date_sub('${currenttime}',1)
 group by a.certa_comcode
 
union all 
 
select 'ZHLP_0252'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)            as Stat_Dt,
       count(distinct a.Item_no)                         as Stat_Num_Amt,
       a.certa_comcode                         as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
  from ${owner_1}.claim_person_loss_approval a
   where injury_dt_ind = '1'
  -- and a.part_zone = '${part_zone}' 
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(date_sub('${currenttime}',1),'YYYY') 
   and to_date(a.verifyenddate) <= date_sub('${currenttime}',1)
 group by a.certa_comcode  
 
 union all
 
 select 'ZHLP_0251'                              as Quota_Cd,
       ''                                       as Quota_Cd_Nm,
       add_months(date_sub('${currenttime}',1),-12)             as Stat_Dt,
       sum(cast(a.maimed_num as decimal(22,9))) as Stat_Num_Amt,
       a.certa_comcode                          as Org_Cd,
       current_timestamp                        as Crt_Dttm
  from ${owner_1}.claim_person_loss_approval a
   where injury_dt_ind = '1'
  -- and a.part_zone = '${part_zone}' 
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(a.verifyenddate) <= add_months(date_sub('${currenttime}',1),-12)
 group by a.certa_comcode
 
union all 
 
select 'ZHLP_0252'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       add_months(date_sub('${currenttime}',1),-12)            as Stat_Dt,
       count(distinct a.Item_no)                         as Stat_Num_Amt,
       a.certa_comcode                         as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
  from ${owner_1}.claim_person_loss_approval a
   where injury_dt_ind = '1'
 --  and a.part_zone = '${part_zone}' 
   and maimed_ind = '1'
   and veriamt_ind = '1'
   and to_date(a.verifyenddate) >= trunc(add_months(date_sub('${currenttime}',1),-12),'YYYY') 
   and to_date(a.verifyenddate) <= add_months(date_sub('${currenttime}',1),-12)
 group by a.certa_comcode  
 
"

#人伤 k项目 触发任务数分子
#人伤 k项目 检出任务 分子 
#人伤 k项目 触发任务数分母 检出任务分母
query_2="
select 'ZHLP_0264'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)            as Stat_Dt,
       count(distinct a.Item_no)                         as Stat_Num_Amt,
       a.verify_emp_org_cd                        as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
  from 
      (
        select Item_no,verify_emp_org_cd from (
           select Item_no,verify_emp_org_cd,row_number() over(partition by Item_no order by verifyenddate desc) rn 
           from ${owner_1}.claim_person_loss_approval  
           where verifyflag in ('1', '3')
        --   and part_zone = '${part_zone}'
        )zz
        where rn =1
      ) a 
      inner join 
      (
      select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
      from ${owner_1}.claim_person_loss_approval
      where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
      and verifyflag in ('1', '3')
    --  and part_zone = '${part_zone}'
      group by Item_no
      ) b
      on a.Item_no = b.Item_no
      inner join ${owner_1}.claim_person_ktm_check_result_base_info c
      on a.Item_no = c.Injured_Cd
      where b.sum_verify_amt > 3000
      and c.Chk_Result = 'true' 
    --  and c.part_zone = '${part_zone}'
 group by a.verify_emp_org_cd
 
union all

select 'ZHLP_0267'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)            as Stat_Dt,
       count(distinct a.Item_no)                         as Stat_Num_Amt,
       a.verify_emp_org_cd                        as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
from 
    (
      select Item_no,verify_emp_org_cd,max_sum_verify_amt from (
         select Item_no,verify_emp_org_cd,sum(max_sum_verify_amt) as max_sum_verify_amt,row_number() over(partition by Item_no order by verifyenddate desc) rn 
         from ${owner_1}.claim_person_loss_approval
         where verifyflag in ('1', '3')
    --     and part_zone = '${part_zone}'
         group by Item_no,verify_emp_org_cd,verifyenddate
      )zz
      where rn =1
    ) a 
    inner join 
    (
    select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
    from ${owner_1}.claim_person_loss_approval
    where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
      and verifyflag in ('1', '3')
   --   and part_zone = '${part_zone}'
    group by Item_no
    ) b
    on a.Item_no = b.Item_no
    inner join (select distinct Injured_Cd,Chk_Result
                  from ${owner_1}.claim_person_ktm_check_result_base_info 
                  --where part_zone = '${part_zone}'
               ) c
    on a.Item_no = c.Injured_Cd
    where b.sum_verify_amt > 3000
    and c.Chk_Result = 'true' 
    and a.max_sum_verify_amt-b.sum_verify_amt > 0
group by a.verify_emp_org_cd 

union all

select 'ZHLP_0265'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)            as Stat_Dt,
       count(distinct a.Item_no)                as Stat_Num_Amt,
       a.verify_emp_org_cd                        as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
  from 
      (
        select Item_no,verify_emp_org_cd from (
           select Item_no,verify_emp_org_cd,row_number() over(partition by Item_no order by verifyenddate desc) rn 
           from ${owner_1}.claim_person_loss_approval  
           where verifyflag in ('1', '3')
         --  and part_zone = '${part_zone}'
        )zz
        where rn =1
      ) a 
      inner join 
      (
      select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
      from ${owner_1}.claim_person_loss_approval
      where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
      and verifyflag in ('1', '3')
    --  and part_zone = '${part_zone}'
      group by Item_no
      ) b
      on a.Item_no = b.Item_no
      inner join ${owner_1}.claim_person_ktm_check_result_base_info c
      on a.Item_no = c.Injured_Cd
      where b.sum_verify_amt > 3000
     --   and c.part_zone = '${part_zone}'
 group by a.verify_emp_org_cd
"


#人伤 k项目 检出金额分子 分子
#人伤 k项目 检出金额分目 分子
query_3="
select 'ZHLP_0269'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)              as Stat_Dt,
       sum(a.max_sum_verify_amt-b.sum_verify_amt) as Stat_Num_Amt,
       a.verify_emp_org_cd                        as Org_Cd,                        
       current_timestamp                       as Crt_Dttm
from 
    (
      select Item_no,verify_emp_org_cd,max_sum_verify_amt from (
         select Item_no,verify_emp_org_cd,max_sum_verify_amt,row_number() over(partition by Item_no order by verifyenddate desc) rn 
         from ${owner_1}.claim_person_loss_approval
         where verifyflag in ('1', '3')
     --    and part_zone = '${part_zone}'
      )zz
      where rn =1
    ) a 
    inner join 
    (
    select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
    from ${owner_1}.claim_person_loss_approval
    where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
      and verifyflag in ('1', '3')
   --   and part_zone = '${part_zone}'
    group by Item_no
    ) b
    on a.Item_no = b.Item_no
    inner join (select distinct Injured_Cd
                  from ${owner_1}.claim_person_ktm_check_result_base_info 
                 where Chk_Result = 'true' 
                  --and part_zone = '${part_zone}'
               ) c
    on a.Item_no = c.Injured_Cd
    where b.sum_verify_amt > 3000
    and a.max_sum_verify_amt-b.sum_verify_amt > 0    
group by a.verify_emp_org_cd
    
union all

select 'ZHLP_0270'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)              as Stat_Dt,
       sum(b.sum_verify_amt)                    as Stat_Num_Amt,
       a.verify_emp_org_cd                        as Org_Cd,                        
       current_timestamp                       as Crt_Dttm    
from 
    (
      select Item_no,verify_emp_org_cd from (
         select Item_no,verify_emp_org_cd,row_number() over(partition by Item_no order by verifyenddate desc) rn 
         from ${owner_1}.claim_person_loss_approval
         where verifyflag in ('1', '3')
      --   and part_zone = '${part_zone}'
      )zz
      where rn =1
    ) a 
    inner join 
    (
    select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
    from ${owner_1}.claim_person_loss_approval
    where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
      and verifyflag in ('1', '3')
   --   and part_zone = '${part_zone}'
    group by Item_no
    ) b
    on a.Item_no = b.Item_no
    inner join (select distinct Injured_Cd
                  from ${owner_1}.claim_person_ktm_check_result_base_info 
                -- where part_zone = '${part_zone}'
                ) c
    on a.Item_no = c.Injured_Cd
    where b.sum_verify_amt > 3000    
group by a.verify_emp_org_cd    
"


#人伤 反黄牛 触发任务数分子
#人伤 反黄牛 触发任务数分母
#人伤 反黄牛 金额检出分子
#人伤 反黄牛 金额检出分母
#人伤 反黄牛 触发金额
query_4="
with 
table_ZHLP_0256_old as(
select 
     comcode,
     itemid,
     sum(sumlossapproval) as sumlossapproval
     from (
     select prplpersonlossapproval.policy_comcode as comcode
       ,prplpersonlossapproval.item_no as itemid
       ,prplpersonlossapproval.sum_loss_apprv_amt as sumlossapproval --总定损金额
 from  ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_05 pp  
 inner join ${owner_1}.claim_person_loss_approval prplpersonlossapproval
       on pp.itemid = prplpersonlossapproval.item_no
 group by prplpersonlossapproval.policy_comcode
          ,prplpersonlossapproval.item_no
          ,prplpersonlossapproval.sum_loss_apprv_amt
     )aa
   group by itemid,comcode
 ),
 table_ZHLP_0256_new as(
 select 
       prplregist.comcode, --承保机构代码
       pp.itemid,
       case when pp.nodetype like '%wound%'   then prplperson.sumnewreallossapprovalamount --总定损金额(含提前结案)
            when pp.nodetype like '%appenw%'   then prplperson.sumnewreallossapprovalamount --总定损金额(含提前结案)
            when pp.nodetype like '%perm%'   then prplperson.sumnewadiustcapamount --总调解金额(含提前结案)
            when pp.nodetype like '%pert%'  and  prplperson.sumnewesticlaimamount is not null and prplperson.sumnewesticlaimamount <> 0 then prplperson.sumnewesticlaimamount --总预计赔偿金额(含提前结案)
            when pp.nodetype like '%pert%'  and (prplperson.sumnewesticlaimamount is null or prplperson.sumnewesticlaimamount = 0)  then prplperson.sumnewclaimamout --总索赔金额(含提前结案)
            else 0 end as chufa_amt --触发金额
from  (select registno
             ,itemid
             ,concat_ws('',collect_set(nodetype)) as nodetype
       from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_09
       group by registno,itemid) pp  
 inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
    on pp.itemid = prplperson.itemid
 inner join ch_zjc.clmbusi_prplregist prplregist --案件基本信息表
    on pp.registno = prplregist.registno
 )
select 
 'ZHLP_0254'                              as Quota_Cd
 ,''                                      as Quota_Cd_Nm
 ,date_sub('${currenttime}',1)              as Stat_Dt
 ,count(distinct item_no )                 as Stat_Num_Amt
 ,policy_comcode                                as Org_Cd 
 ,current_timestamp                       as Crt_Dttm    
 from(
       select b.item_no,b.policy_comcode 
       from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_05 a
       inner join ${owner_1}.claim_person_loss_approval b
       on a.itemid = b.item_no
       union 
       select a.itemid as item_no,b.comcode as policy_comcode
       from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_09 a
       inner join ch_zjc.clmbusi_prplregist b
       on a.registno = b.registno
       where b.dml_type<> 'D'
       )t
 group by policy_comcode

union all

select 
    'ZHLP_0255'                                as Quota_Cd
    ,''                                        as Quota_Cd_Nm
    ,date_sub('${currenttime}',1)                as Stat_Dt
    ,count(distinct t.item_no)                  as Stat_Num_Amt
    ,t.policy_comcode                                as Org_Cd  
    ,current_timestamp                         as Crt_Dttm    
from(
     select b.item_no,b.policy_comcode 
      from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_06 a
     inner join ${owner_1}.claim_person_loss_approval b
            on a.itemid = b.item_no
     union 
     select a.itemid as item_no,b.comcode as policy_comcode
      from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_08 a
     inner join ch_zjc.clmbusi_prplregist b
            on a.registno = b.registno
     inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
           on a.itemid = prplperson.itemid
     where b.dml_type<> 'D' and prplperson.dml_type<> 'D'
)t group by t.policy_comcode

union all

select 'ZHLP_0258'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)              as Stat_Dt,
       sum(a.Reduce_Amt)                        as Stat_Num_Amt,
       a.Policy_Org_No                               as Org_Cd,                        
       current_timestamp                       as Crt_Dttm    
from
    (
    select Regist_No,Reduce_Amt,Policy_Org_No from (
       select Regist_No,Reduce_Amt,Policy_Org_No,row_number() over(partition by Regist_No order by End_Dttm desc) rn --排序字段
                 from ${owner_1}.claim_task_reduce_compendate_base_info
        where to_date(End_Dttm) <= date_sub('${currenttime}',1) --降赔审核通过日期  
          -- and part_zone = '${part_zone}'
     ) aa 
     where aa.rn = 1
    ) a
    inner join(
      select regist_no from (
         select registno as regist_no
         from ${owner_1}.tmp_claim_person_scalp_reverse_check_rule_base_info_02 --反嫁接反黄牛预测结果表
         where  (risklevel = '1' and  stage like 'fhn%' and flag = '2') 
             or (risklevel = 'H' and rulename like '%FKS%' and flag = '1')
         union
         select regist_no
         from ${owner_1}.claim_person_scalp_reverse_check_rule_base_info --反嫁接风险因子信息表
         where Etl_Src_Type = 'af' and Etl_Src_Cd ='2' and ishighrisk = '1'             
         )aa  group by regist_no
     ) c 
    on a.Regist_No = c.Regist_No
group by a.Policy_Org_No

union all

select 'ZHLP_0259'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)                as Stat_Dt,
       sum(a.Reduce_Amt)                        as Stat_Num_Amt,
       a.Policy_Org_No                               as Org_Cd,                        
       current_timestamp                       as Crt_Dttm    
from
    (
    select Regist_No,Reduce_Amt,Policy_Org_No from (
       select Regist_No,Reduce_Amt,Policy_Org_No,row_number() over(partition by Regist_No order by End_Dttm desc) rn --排序字段
                 from ${owner_1}.claim_task_reduce_compendate_base_info
        where to_date(End_Dttm) <= date_sub('${currenttime}',1) --降赔审核通过日期  
        --  and part_zone = '${part_zone}'
     ) aa 
     where aa.rn = 1
    ) a
group by a.Policy_Org_No

union all

select 'ZHLP_0256'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)            as Stat_Dt,
       sum(a.chufa_amt)                        as Stat_Num_Amt,
       a.comcode                               as Org_Cd,                        
       current_timestamp                       as Crt_Dttm    
from 
(
  select a.chufa_amt,a.comcode,a.itemid from 
  table_ZHLP_0256_new a
  left join 
  table_ZHLP_0256_old b
  on a.itemid = b.itemid
  where b.itemid is null
  union 
  select sumlossapproval as chufa_amt,comcode,itemid from table_ZHLP_0256_old
)a group by a.comcode
"

#防护网 超标预警金额占比 分子
#防护网 超标预警金额占比 分母
query_5="
select 'ZHLP_0261'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)                as Stat_Dt,
       sum(c.reallossapprovalamount)           as Stat_Num_Amt,
       a.certa_comcode                         as Org_Cd,                        
       current_timestamp                       as Crt_Dttm            
from 
    (
      select certa_comcode,Item_no from (
         select certa_comcode,Item_no,row_number() over(partition by Item_no order by verifyenddate desc) rn 
         from ${owner_1}.claim_person_loss_approval 
          where verifyflag in ('1', '3') 
         --   and part_zone = '${part_zone}'  
      )zz
      where rn =1
    ) a 
    inner join 
    (
    select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
    from ${owner_1}.claim_person_loss_approval 
    where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
     -- and part_zone = '${part_zone}'
      and verifyflag in ('1', '3')
    group by Item_no
    ) b
    on a.Item_no = b.Item_no
    inner join 
    (
    select Item_No,sum(Loss_Aprv_Amt-Cost_Refrence_Amt) as reallossapprovalamount
    from ${owner_1}.claim_person_over_payment_fee_base_info --where part_zone = '${part_zone}'
    group by Item_No
    )c
    on a.Item_no = c.Item_No
    inner join (select itemid from ch_zjc.clmbusi_prplperson where sumlossapprovalamount - sumreferenceamout > 0) e
    on a.Item_no = e.itemid
group by a.certa_comcode 

union all

select 'ZHLP_0262'                             as Quota_Cd,
       ''                                      as Quota_Cd_Nm,
       date_sub('${currenttime}',1)              as Stat_Dt,
       sum(b.sum_verify_amt)                    as Stat_Num_Amt,
       a.certa_comcode                         as Org_Cd,                        
       current_timestamp                       as Crt_Dttm    
from 
   (
     select certa_comcode,Item_no from (
        select certa_comcode,Item_no,row_number() over(partition by Item_no order by verifyenddate desc) rn 
        from ${owner_1}.claim_person_loss_approval
        where verifyflag in ('1', '3')
      --   and part_zone = '${part_zone}' 
     )zz
     where rn =1
   ) a 
   inner join 
   (
   select Item_no, sum(sum_verify_amt) as sum_verify_amt --核损最终的金额
   from ${owner_1}.claim_person_loss_approval 
   where to_date(verifyenddate) = date_sub('${currenttime}',1) --核损通过时间
   --  and part_zone = '${part_zone}'
     and verifyflag in ('1', '3')
   group by Item_no
   ) b
   on a.Item_no = b.Item_no
   inner join 
   (
   select Item_No,sum(Loss_Aprv_Amt-Cost_Refrence_Amt) as reallossapprovalamount
   from ${owner_1}.claim_person_over_payment_fee_base_info --where part_zone = '${part_zone}'
   group by Item_No
   )c
   on a.Item_no = c.Item_No   
   inner join (select itemid from ch_zjc.clmbusi_prplperson where sumlossapprovalamount - sumreferenceamout > 0) e
   on a.Item_no = e.itemid   
group by a.certa_comcode
"

query_6="
select 
    a.Quota_Cd
    ,a.Quota_Cd_Nm
    ,a.Stat_Dt
    ,a.Stat_Num_Amt
    ,a.Org_Cd
    ,b.levl_1_cmpn_no                                      as comcode1
    ,b.levl_2_cmpn_no                                      as comcode2
    ,b.levl_3_cmpn_no                                      as comcode3
    ,b.levl_4_cmpn_no                                      as comcode4
    ,b.levl_5_cmpn_no                                      as comcode5
    ,b.levl_6_cmpn_no                                      as comcode6
    ,c.province_code
    ,c.city_code
    ,c.county_code
    ,date_format(a.Crt_Dttm, 'yyyy-MM-dd HH:mm:ss')        as Crt_Dttm
    ,'I'                                                   as  etl_stat_cd
    ,''                                                    as  etl_sys_cd
    ,'CLAIM_QUOTA_MODEL_02.sh'                             as  etl_job
    ,''                                                    as  etl_src
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_inst_dttm
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_upd_dttm
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_zyy_tmp} a
left join ${owner_2}.employee_company_structure_bussiness_A b
    on a.Org_Cd = b.company_no
left join ${owner_2}.dt_t_pub_policy_region_cfg c
    on  b.company_no = c.org_code
"


query_7="
alter table ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_send drop if exists partition(part_zone='$delete_part_zone');
alter table ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_send add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_send partition(part_zone = '${part_zone}')
select 
       t1.Quota_Cd         
      ,t1.Quota_Cd_Nm      
      ,t1.Stat_Dt          
      ,t1.Stat_Num_Amt     
      ,t1.Org_Cd           
      ,t1.Org_No_1         
      ,t1.Org_No_2         
      ,t1.Org_No_3         
      ,t1.Org_No_4         
      ,t1.Org_No_5         
      ,t1.Org_No_6         
      ,t1.Prvc_Cd          
      ,t1.City_Cd          
      ,t1.Coty_Cd          
      ,t1.Crt_Dttm         
      ,'D' as Etl_Stat_Cd      
      ,t1.Etl_Sys_Cd       
      ,t1.Etl_Job          
      ,t1.Etl_Src          
      ,t1.Etl_Inst_Dttm    
      ,t1.Etl_Upd_Dttm     
      ,t1.rowlock          
from ${owner_2}.CLAIM_QUOTA_MODEL_02 t1 
left join ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_part t2
       on t1.Quota_Cd = t2.Quota_Cd
       and t1.Stat_Dt = t2.Stat_Dt
       and t1.Org_Cd = t2.Org_Cd
where t1.part_zone = '${part_zone}' and t2.Quota_Cd is null
union all
select 
      Quota_Cd         
      ,Quota_Cd_Nm      
      ,Stat_Dt          
      ,Stat_Num_Amt     
      ,Org_Cd           
      ,Org_No_1         
      ,Org_No_2         
      ,Org_No_3         
      ,Org_No_4         
      ,Org_No_5         
      ,Org_No_6         
      ,Prvc_Cd          
      ,City_Cd          
      ,Coty_Cd          
      ,Crt_Dttm         
      ,Etl_Stat_Cd      
      ,Etl_Sys_Cd       
      ,Etl_Job          
      ,Etl_Src          
      ,Etl_Inst_Dttm    
      ,Etl_Upd_Dttm     
      ,rowlock          
from ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_part
"

query_8="
alter table ${owner_2}.CLAIM_QUOTA_MODEL_02 add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${owner_2}.CLAIM_QUOTA_MODEL_02 partition(part_zone = '${part_zone}')
select 
      Quota_Cd         
      ,Quota_Cd_Nm      
      ,Stat_Dt          
      ,Stat_Num_Amt     
      ,Org_Cd           
      ,Org_No_1         
      ,Org_No_2         
      ,Org_No_3         
      ,Org_No_4         
      ,Org_No_5         
      ,Org_No_6         
      ,Prvc_Cd          
      ,City_Cd          
      ,Coty_Cd          
      ,Crt_Dttm         
      ,Etl_Stat_Cd      
      ,Etl_Sys_Cd       
      ,Etl_Job          
      ,Etl_Src          
      ,Etl_Inst_Dttm    
      ,Etl_Upd_Dttm     
      ,rowlock          
from ${owner_2}.tmp_CLAIM_QUOTA_MODEL_02_part"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

#Shlog "INFO" "人伤 k项目 触发任务数分子"  ${logfile}
#Shlog "INFO" "人伤 k项目 检出任务 分子"  ${logfile}
#Shlog "INFO" "人伤 k项目 触发任务数分母 检出任务分母"  ${logfile}
#Insert_Overwrite "${query_2}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "人伤 k项目 检出金额分子 分子"  ${logfile}
#Shlog "INFO" "人伤 k项目 检出金额分目 分子"  ${logfile}
#Insert_Append "${query_3}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "人伤 反黄牛 触发任务数分子"  ${logfile}
Shlog "INFO" "人伤 反黄牛 触发任务数分母"  ${logfile}
Shlog "INFO" "人伤 反黄牛 金额检出分子"  ${logfile}
Shlog "INFO" "人伤 反黄牛 金额检出分母"  ${logfile}
Shlog "INFO" "人伤 反黄牛 触发金额"  ${logfile}
Insert_Overwrite "${query_4}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

#Shlog "INFO" "防护网 超标预警金额占比 分子"  ${logfile}
#Shlog "INFO" "防护网 超标预警金额占比 分母"  ${logfile}
#Insert_Append "${query_5}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "数据插入当日临时表，与机构做关联"  ${logfile}
Insert_Overwrite "${query_6}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "数据插入发送表，并对比生成回退数据"  ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "数据插入落地表"  ${logfile}
Insert_Partition "${query_8}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_02" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_QUOTA_MODEL_02.sh"   ${logfile}
Shlog "INFO" "智慧理赔风险监控与流程监控-模型类基础指标信息数据"   ${logfile}

Refresh_Table "${owner_2}" "${table_zyy_tmp}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


