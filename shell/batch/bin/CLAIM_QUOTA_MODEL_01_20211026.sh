#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_01.sh
#脚本功能:      模型类指标信息
#编写人  :      developers_name liyang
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
table_zzt_tmp="${owner_1}.tmp_claim_person_loss_approval_2"
table_regist_tmp="${owner_1}.tmp_claim_regist_base_info_6 "
table_zyy_tmp="${owner_2}.tmp_claim_quota_model_01"
tmp_table_part="${owner_2}.tmp_claim_quota_model_01_part"
tmp_table_send="${owner_2}.tmp_claim_quota_model_01_send"
table="${owner_2}.claim_quota_model_01"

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

# 创建临时表
query_0="
create table  if not exists ${table_zyy_tmp}(
    quota_code      string,
    quota_code_name string,
    statistic_time  string,
    statistic_num   double,
    comcode         string,
    crt_time        string
)
stored as parquet    
;
create table if not exists ${table_zzt_tmp}
(
registno   string,
operatetimeforhis   string,
rn   bigint
) 
stored as parquet
;


"

# ZHLP_0059 生成风险规则数据 到临时表
query_6_a="
select distinct p.registno,p.operatetimeforhis,1
from (
select registno,rulecode_2,operatetimeforhis from (
select p.registno,rulecode,operatetimeforhis
   from (select registno, --报案号
                replace (codetype,'\'','') as rulecode, --规则代码
                operatetimeforhis,
                row_number() over(partition by registno order by operatetimeforhis desc) rn --排序字段
           from ch_zjc.clmbusi_prplreversegraftinfo --反嫁接风险因子信息表
          where score >= 810
             and to_date(operatetimeforhis) = date_sub('${currenttime}',1) 
            and dml_type <> 'D'
            ) p
  where p.rn = 1
  ) a
lateral view explode(split(rulecode,',')) myTable as rulecode_2
) p
inner join ch_zjc.clmbusi_prpdconfig prpdconfig 
on p.rulecode_2 = prpdconfig.codetype
union
select distinct p.registno,p.operatetimeforhis,1
from (
select registno,rulecode_2,operatetimeforhis from (
select p1.registno,rulecode,operatetimeforhis
   from (select registno, --报案号
                replace (tiggergraftfactors,'\'','') as rulecode, --规则代码
                operatetimeforhis,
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

# ZHLP_0060 ZHLP_0062 人伤反嫁接模型数据 到临时表
query_6_b="
select 
     m.registno      as registno               
    ,m.vfield8       as vfield8                
    ,m.vfield21      as vfield21               
    ,m.endtime       as endtime                
    ,m.inbox         as inbox                  
    ,m.rn            as rn                     
    ,m.comcode       as comcode                
    ,n.reducepay     as reduce_comp_money      
 from 
     (select 
          registno
         ,vfield8
         ,vfield21
         ,endtime
         ,inbox
         ,comcode
         ,row_number() over(partition by vfield8 order by createtime desc) rn
     from ch_zjc.clmbusi_t_edf_task a 
     where dml_type != 'D'
         and tasktype in ('BranchReduceCompensateAudit','HeadReduceCompensateAudit')
     union all
     select 
          registno
         ,vfield8
         ,vfield21
         ,endtime
         ,inbox
         ,comcode
         ,row_number() over(partition by vfield8 order by createtime desc) rn
     from ch_zjc.clmbusi_t_edf_taskhis a 
     where dml_type != 'D'
         and tasktype in ('BranchReduceCompensateAudit','HeadReduceCompensateAudit')
     ) m left join ch_zjc.clmbusi_prplreducecompensate n
       on m.vfield8 = n.brachno
       where n.casetypecode in ('02', '3', '003') --02车险人伤打假 3人伤打假 003车险人伤打假
        and n.dml_type<>'D'
        and n.typedetailcode in ('00301','00302','00303','00304','00305','00306','00307','00308','00309','0201','0202','0203','0204','0205','0206','0207','0208','0209','301','302','303','304','305','306','307','308','309')
        and m.rn = '1'
        and m.vfield21 = 'Y' --是否同意 Y同意 N不同意
"

# 2~4 自建反欺诈系统-触发率
#自建反欺诈系统-触发件数
#报案件数（查勘口径）
# ----XXXXXXXXXXXXXXXXXXXXXXX----6~8 自建反欺诈系统-调查率
#自建反欺诈系统-调查件数
#自建反欺诈系统-检出率
#自建反欺诈系统-检出件数
# 自建反欺诈系统-已决案件量
# --自建反欺诈系统-检出金额
query_1="
select  
    'ZHLP_0030'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,to_date(t.check_af_operate_time)    as  statistic_time
    ,COUNT(1)                                           as  statistic_num
    ,check_comcode                                      as  comcode
    ,current_timestamp                                       as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.check_af_operate_time) = date_sub('${currenttime}',1) 
--    and t.part_zone = ${part_zone}
 group by  
        check_comcode
        ,to_date(t.check_af_operate_time)

union all 

select 
    'ZHLP_0029'                                 as quota_code
    ,''                                          as quota_code_name
    ,to_date(t.checkdate)        as statistic_time
    ,count(1)                                    as statistic_num
    ,check_comcode                               as comcode
    ,current_timestamp                                as crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.checkdate) = date_sub('${currenttime}',1) 
  --  and t.part_zone = ${part_zone}
 group by 
    check_comcode, 
    to_date(t.checkdate)

union all 

select 
    'ZHLP_0031'                                  as  quota_code
    ,''                                          as  quota_code_name
    ,to_date(t.gen_siu_time)     as  statistic_time
    ,count(1)                                    as  statistic_num
    ,check_comcode                               as  comcode
    ,current_timestamp                                as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.gen_siu_time) = date_sub('${currenttime}',1) 
    and t.check_af_sign = '1'
   -- and t.part_zone = ${part_zone}
 group by 
    check_comcode
    ,to_date(t.gen_siu_time) 

union all 

select 
    'ZHLP_0035'                              as  quota_code
    ,''                                      as  quota_code_name
    ,to_date(t.endcasedate)  as  statistic_time
    ,count(1)                                as  statistic_num
    ,check_comcode                           as  comcode
    ,current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where  t.check_af_sign = '1' --反欺诈触发状态 
    and (t.check_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
  --  and t.part_zone = ${part_zone}
 group by 
    check_comcode
    ,to_date(t.endcasedate) 

union all 

select 
    'ZHLP_0034'                             as  quota_code,
    ''                                      as  quota_code_name,
    to_date(t.endcasedate)  as  statistic_time,
    count(distinct t.registno)                                as  statistic_num,
    check_comcode                           as  comcode,
    current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 inner join ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
  on t.registno = clmbusi_prplriskrespruleinfo.registno
 where t.recancelflag = '0'
  and clmbusi_prplriskrespruleinfo.dml_type <> 'D'
  and clmbusi_prplriskrespruleinfo.nodetype = 'check'
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
  --  and t.part_zone = ${part_zone}
 group by 
    check_comcode
    ,to_date(t.endcasedate)
union all 

select 
    'ZHLP_0036'                              as  quota_code
    ,''                                      as  quota_code_name
    ,to_date(t.endcasedate)  as  statistic_time
    ,sum((case when check_frand_rl_money > endcase_money then nvl(check_frand_rl_money, 0) else nvl(endcase_money, 0) end))
                                           as  statistic_num
    ,check_comcode                           as  comcode
    ,current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where t.check_af_sign = '1' --反欺诈触发状态 
    and (t.check_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
  --  and t.part_zone = ${part_zone}
 group by 
    check_comcode
    ,to_date(t.endcasedate) 
"

# ----XXXXXXXXXXXXXXXXXXXXXXX----14~16 A项目-锁死规则触发率
# --口径描述：当日核损通过曾触发锁死规则任务数（根据定损单号去重）/当日核损通过任务数
# 锁死规则触发任务数（核损口径）
#  A项目-核损完成任务数（车） certa_comcode
#  核损完成任务数（车）  policy_comcode
# ----XXXXXXXXXXXXXXXXXXXXXXX----17 A项目-锁死规则触发任务数
# --口径描述： 当日A项目锁死规则触发任务数
# 锁死规则触发任务数（触发口径）
#  ----XXXXXXXXXXXXXXXXXXXXXXX----85 A项目锁死规则初步检出金额
# --口径描述： 触发锁死规则的时间，触发A项目锁死规则定损单的查勘提交金额
# 锁死规则初步检出金额
query_2="
select 'ZHLP_0037'                            as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')   --核损状态  核损通过
    and t.a_llocking_flag = '1'  --A项目_死锁触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
  --  and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate) 

union all 

select 
    'ZHLP_0210'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')  --核损状态  核损通过
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)  
  --  and t.part_zone = ${part_zone}
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0216'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.policy_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')  --核损状态  核损通过
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)  
  --  and t.part_zone = ${part_zone}
 group by t.policy_comcode,to_date(t.verifyenddate)    
union all 

select 
    'ZHLP_0039'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3')   --核损状态  核损通过
    and t.a_llocking_flag = '1'  --A项目_死锁触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
 --   and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate) 

union all 

select 
    'ZHLP_0040'                                 as  quota_code
    ,''                                         as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,sum(a_llocking_loss_money)                 as  statistic_num
    ,t.certa_comcode                            as  comcode
    ,current_timestamp                               as  crt_time
  from ${owner_1}.claim_car_loss_approval t
 where  t.verifyflag in ('1','3')
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
    and t.a_llocking_loss_money is not null
    and a_llocking_loss_money > 0
  --  and t.part_zone = ${part_zone}
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
"

# ----XXXXXXXXXXXXXXXXXXXXXXX----18~20 A项目-预警规则触发率
# --口径描述： 当日核损通过曾触发预警规则任务数（根据定损单号去重）/当日核损通过任务数
# 预警规则触发任务数（核损口径）
# ----XXXXXXXXXXXXXXXXXXXXXXX----21 A项目-预警规则触发任务数
# --口径描述： 当日触发A项目预警规则任务数
# --A项目-预警规则触发任务数（触发口径）
# ----XXXXXXXXXXXXXXXXXXXXXXX----22~24 A项目-预警规则件数检出率
# --口径描述： 当日核损通过且曾触发预警规则减损任务数/当日核损通过曾触发预警规则总任务数
# --A项目-预警规则检出件数
# ----XXXXXXXXXXXXXXXXXXXXXXX----25~27 A项目-预警规则金额检出率
# --口径描述： 当日核损通过，A项目预警规则初步检出金额/当日核损通过曾触发预警规则总金额（核损通过的金额）*100%
# --A项目预警规则初步检出金额
# --A项目-预警规则触发总金额
query_3="
select 
    'ZHLP_0041'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') 
    and t.a_warning_flag = '1'
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
 --   and t.part_zone = ${part_zone}  
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0043'                                as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') 
    and t.a_warning_flag = '1'
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
 --   and t.part_zone = ${part_zone}  
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0044'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
    and t.first_reduce_loss_flag = '1' --减损标记
    and t.a_warning_flag = '1' -- A项目_预警触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
  --  and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0046'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,sum(first_reduce_loss_money)             as  statistic_num  --初步检出金额
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
    and t.first_reduce_loss_flag = '1' --减损标记
    and t.a_warning_flag = '1' -- A项目_预警触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
 --   and t.part_zone = ${part_zone}  
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0047'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,sum(sumverifyloss)                       as  statistic_num --核损最终的金额
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
    and t.a_warning_flag = '1' -- A项目_预警触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)
  --  and t.part_zone = ${part_zone}  
 group by 
    t.certa_comcode,
    to_date(t.verifyenddate)
"

# ----XXXXXXXXXXXXXXXXXXXXXXX---- 29~31 K项目-触发率
# --口径描述： 当日核损通过且曾触发k项目风险提示的任务数（要根据定损单号去重）/当日核损通过任务数*100%
# --K项目-触发任务数（核损口径）
# ----XXXXXXXXXXXXXXXXXXXXXXX----32 K项目-触发任务数
# --口径描述： 当日触发K项目风险提示的任务数
# --K项目-触发任务数（触发口径）
# ----XXXXXXXXXXXXXXXXXXXXXXX----33~35 K项目-件数检出率
# --口径描述： 当日核损通过，曾触发风险提示且产生减损的任务数（根据定损单号去重）/曾触发风险提示任务数*100%。
# --K项目-检出件数
# ----XXXXXXXXXXXXXXXXXXXXXXX----36~38 K项目-金额检出率
# --口径描述： 当日核损通过，K项目初步检出金额/曾触发风险提示任务的最终核损金额*100%
# --K项目-初步检出金额
# --K项目-触发总金额
query_4="
select 
    'ZHLP_0049'                               as  quota_code
    ,''                                as  quota_code_name
    ,to_date(t.k_date)  as  statistic_time
    ,count(1)                          as  statistic_num
    ,t.certa_comcode                   as  comcode
    ,current_timestamp                      as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.k_flag = '1' --K项目_风险触发状态
    and to_date(t.k_date) = date_sub('${currenttime}',1) 
    and t.verifyflag in ('1','3') 
  --  and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.k_date)
union all 

select 
    'ZHLP_0051'                        as  quota_code
    ,''                                as  quota_code_name
    ,to_date(t.k_date)  as  statistic_time
    ,count(1)                          as  statistic_num
    ,t.certa_comcode                   as  comcode
    ,current_timestamp                      as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.k_flag = '1' --K项目_风险触发状态
    and to_date(t.k_date) = date_sub('${currenttime}',1) 
    and t.verifyflag in ('1','3') 
 --   and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.k_date)
union all 

select 
    'ZHLP_0052'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
   and t.end_reduce_loss_money >0
   and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
 --  and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0054'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,sum(end_reduce_loss_money)               as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
    and end_reduce_loss_money >0 --减损标记
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
  --  and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
union all 

select 
    'ZHLP_0055'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,sum(sumverifyloss)                       as  statistic_num
    ,t.certa_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_car_loss_approval t
 where t.verifyflag in ('1','3') --核损通过
    and t.k_flag = '1' --K项目_风险触发状态
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1) 
 --   and t.part_zone = ${part_zone} 
 group by 
    t.certa_comcode
    ,to_date(t.verifyenddate)
"

# ----XXXXXXXXXXXXXXXXXXXXXXX----40~42 人伤反嫁接模型-触发率
# --口径描述： 当日核损通过，曾触发高风险的任务数/当日核损通过全部任务数
# --人伤反嫁接模型-触发任务数（核损口径）
# 核损通过任务数（人）   人伤反嫁接模型-触发率-【分母】
# 核损通过任务数（人）    自动核损-【分母】
#人伤反嫁接模型-触发金额（核损口径）
query_5="
with 
table_ZHLP_0225_old as(
select 
     comcode,
     itemid,
     sum(sumlossapproval) as sumlossapproval
     from (
     select t.policy_comcode as comcode
           ,t.item_no as itemid
           ,t.sum_loss_apprv_amt as sumlossapproval --总定损金额
      from  ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03 pp  
      inner join ${owner_1}.claim_person_loss_approval t
            on pp.itemid = t.item_no
      group by t.policy_comcode
              ,t.item_no
              ,t.sum_loss_apprv_amt
     )aa
   group by itemid,comcode
 ),
 table_ZHLP_0225_new as(
 select 
       prplregist.comcode, --承保机构代码
       pp.itemid,
       case when pp.nodetype like '%wound%' then prplperson.sumnewreallossapprovalamount --**总定损金额(含提前结案)
            when pp.nodetype like '%appenw%'  then prplperson.sumnewreallossapprovalamount --**总定损金额(含提前结案)
            when pp.nodetype like '%perm%'  then prplperson.sumnewadiustcapamount --**总调解金额(含提前结案)
            when pp.nodetype like '%pert%'  and prplperson.sumnewesticlaimamount is not null and prplperson.sumnewesticlaimamount <> 0 then prplperson.sumnewesticlaimamount --**总预计赔偿金额(含提前结案)
            when pp.nodetype like '%pert%'  and (prplperson.sumnewesticlaimamount is null or prplperson.sumnewesticlaimamount = 0)  then prplperson.sumnewclaimamout --**总索赔金额(含提前结案)
            else 0 end as chufa_amt --触发金额
from  (select registno
             ,itemid
             ,concat_ws('',collect_set(nodetype)) as nodetype
       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07
       group by registno,itemid) pp  
 inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
    on pp.itemid = prplperson.itemid
 inner join ch_zjc.clmbusi_prplregist prplregist--案件基本信息表
    on pp.registno = prplregist.registno
 )
 
select 
 'ZHLP_0057'                             as  quota_code
 ,''                                     as  quota_code_name
 ,date_sub('${currenttime}',1)           as statistic_time
 ,count(distinct item_no )               as statistic_num
 ,policy_comcode                         as comcode
 ,current_timestamp                      as crt_time
 from(
       select b.item_no,b.policy_comcode 
       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03 a
       inner join ${owner_1}.claim_person_loss_approval b
       on a.itemid = b.item_no
       union 
       select a.itemid as item_no,b.comcode as policy_comcode
       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07 a
       inner join ch_zjc.clmbusi_prplregist b
       on a.registno = b.registno
       where b.dml_type<> 'D'
       )t
 group by policy_comcode
 
union all 

select 
    'ZHLP_0209'                                as  quota_code
    ,''                                        as  quota_code_name
    ,date_sub('${currenttime}',1)              as  statistic_time
    ,count(distinct t.item_no)                 as  statistic_num
    ,t.policy_comcode                          as  comcode
    ,current_timestamp                         as  crt_time
from(
     select b.item_no,b.policy_comcode 
      from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_04 a
     inner join ${owner_1}.claim_person_loss_approval b
            on a.itemid = b.item_no
     union 
     select a.itemid as item_no,b.comcode as policy_comcode
      from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_08 a
     inner join ch_zjc.clmbusi_prplregist b
            on a.registno = b.registno
     inner join ch_zjc.clmbusi_prplperson prplperson --理赔涉案人员基本表
           on a.itemid = prplperson.itemid
     where b.dml_type<> 'D' and prplperson.dml_type<> 'D'
)t group by t.policy_comcode

union all

select 
    'ZHLP_0217'                               as  quota_code
    ,''                                       as  quota_code_name
    ,to_date(t.verifyenddate)  as  statistic_time
    ,count(1)                                 as  statistic_num
    ,t.policy_comcode                          as  comcode
    ,current_timestamp                             as  crt_time
 from ${owner_1}.claim_person_loss_approval t
 where t.verifyflag in ('1','3')  --核损状态  核损通过
    and to_date(t.verifyenddate) = date_sub('${currenttime}',1)  
 group by t.policy_comcode,to_date(t.verifyenddate)
 
 union all
 
select  
    'ZHLP_0225'                                         as  quota_code
    ,''                                                 as  quota_code_name
    ,date_sub('${currenttime}',1)                       as  statistic_time
    ,sum(chufa_amt)                                     as  statistic_num
    ,comcode                                            as  comcode
    ,''                                                 as  crt_time
   from ( select a.chufa_amt,a.comcode,a.itemid from 
           table_ZHLP_0225_new a
           left join 
           table_ZHLP_0225_old b
           on a.itemid = b.itemid
           where b.itemid is null
           union 
           select sumlossapproval as chufa_amt,comcode,itemid from table_ZHLP_0225_old) a
 group by comcode
"

# 43 人伤反嫁接模型-触发任务数
# --口径描述： 当日曾触发高风险的任务数量
# --人伤反嫁接模型-触发任务数（触发口径）
# 44 人伤反嫁接模型-人伤打假金额
#--口径描述： 当日降赔金额审核通过，案件申报类型为“车险人伤打假”的，且曾触发高风险提示的人伤打假金额
# --人伤反嫁接模型-人伤打假金额
# -45~47 人伤反嫁接模型-金额检出率
# --口径描述： 当日，人伤打假金额/人伤打假对应的结案金额
# --人伤反嫁接模型-触发高风险结案金额
query_6="
select 
 'ZHLP_0059'                             as  quota_code
 ,''                                     as  quota_code_name
 ,date_sub('${currenttime}',1)           as statistic_time
 ,count(distinct item_no )               as statistic_num
 ,policy_comcode                         as comcode
 ,current_timestamp                      as crt_time
 from(
       select b.item_no,b.policy_comcode 
       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03 a
       inner join ${owner_1}.claim_person_loss_approval b
       on a.itemid = b.item_no
       union 
       select a.itemid as item_no,b.comcode as policy_comcode
       from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07 a
       inner join ch_zjc.clmbusi_prplregist b
       on a.registno = b.registno
       where b.dml_type<> 'D'
       )t
 group by policy_comcode
 
union all

select 
    'ZHLP_0060'                                        as  quota_code
    ,''                                                as  quota_code_name
    ,date_sub('${currenttime}',1)                      as  statistic_time --降赔金审核通过时间
    ,sum(cast(t.reduce_comp_money as double))          as  statistic_num --申报减损金额
    ,t.comcode                                         as  comcode  --定损员所属机构
    ,current_timestamp                                 as  crt_time
 from ${table_regist_tmp} t
   inner join (
               select distinct registno from (
                  select registno
                        ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
                  from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反嫁接反黄牛预测结果表
                  where  risklevel = '1' and  stage in ('fjj','fjjTrace') and flag = '2'
                  union 
                  select registno
                        ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
                  from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反欺诈风险结果规则信息表
                  where risklevel = 'H' and rulename like '%人伤反嫁接%' and flag = '1'
                  union 
                  select regist_no as registno
                       ,row_number() over(partition by regist_no order by Operaterhis_Dttm desc) rn --排序字段
                  from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --自定义反嫁接规则集表
                  where ishighrisk = '1' and Etl_Src_Cd = '2' and Etl_Src_Type = 'raf'                    
              )aa 
              where rn =1
              ) t2
   on t.registno = t2.registno
 where to_date(t.endtime) <= date_sub('${currenttime}',1)
 group by t.comcode
union all

select 
    'ZHLP_0062'                                        as  quota_code
    ,''                                                as  quota_code_name
    ,date_sub('${currenttime}',1)                      as  statistic_time --降赔金审核通过时间
    ,sum(cast(t.reduce_comp_money as double))          as  statistic_num --申报减损金额
    ,t.comcode                                         as  comcode  --定损员所属机构
    ,current_timestamp                                 as  crt_time
 from ${table_regist_tmp} t
 where to_date(t.endtime) <= date_sub('${currenttime}',1) 
 group by t.comcode  
"

# -- 自建反欺诈系统-触发率（定损口径）-【分子】    自建反欺诈系统-触发件数（定损口径）    ZHLP_0134
# -- 自建反欺诈系统-触发件数（定损口径）    自建反欺诈系统-触发件数（定损口径）    ZHLP_0134
# -- 自建反欺诈系统-调查率（定损口径）-【分母】    自建反欺诈系统-触发件数（定损口径）    ZHLP_0134
# -- 自建反欺诈系统-触发率（定损口径）-【分母】    报案件数（定损口径）    ZHLP_0135
# -- 自建反欺诈系统-触发率（查勘定损口径）-【分子】    自建反欺诈系统-触发件数（查勘定损口径）    ZHLP_0136
# -- 自建反欺诈系统-触发件数（查勘定损口径）    自建反欺诈系统-触发件数（查勘定损口径）    ZHLP_0136
# -- 自建反欺诈系统-调查率（查勘定损口径）-【分母】    自建反欺诈系统-触发件数（查勘定损口径）    ZHLP_0136
# -- 自建反欺诈系统-触发率（查勘定损口径）-【分母】    报案件数（查勘定损口径）    ZHLP_0137
# -- 自建反欺诈系统-调查率（定损口径）-【分子】    自建反欺诈系统-调查件数（定损口径）    ZHLP_0138
# -- 自建反欺诈系统-调查率（查勘定损口径）-【分子】    自建反欺诈系统-调查件数（查勘定损口径）    ZHLP_0139
query_7="
select  
    'ZHLP_0134'                                      as  quota_code
    ,''                                              as  quota_code_name
    ,to_date(t.certa_af_operate_time) as  statistic_time
    ,COUNT(1)                                        as  statistic_num
    ,certa_comcode                                   as  comcode
    ,current_timestamp                                    as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.certa_af_operate_time) = date_sub('${currenttime}',1) 
  --  and t.part_zone = ${part_zone}
 group by  certa_comcode
         ,to_date(t.certa_af_operate_time) 
union all

select 
    'ZHLP_0135'                                 as quota_code,
    ''                                          as quota_code_name,
    to_date(t.certa_date)       as statistic_time,
    count(1)                                    as statistic_num,
    certa_comcode                               as comcode,
    current_timestamp                                as crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.certa_date) = date_sub('${currenttime}',1) 
 --   and t.part_zone = ${part_zone}
 group by 
    certa_comcode
    ,to_date(t.certa_date) 
union all

select  'ZHLP_0136'                                       as  quota_code
       ,''                                                as  quota_code_name
       ,date_sub('${currenttime}',1) as  statistic_time
       ,COUNT(1)                                          as  statistic_num
       ,certa_comcode                                     as  comcode
       ,current_timestamp                                      as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where (to_date(t.check_af_operate_time) = date_sub('${currenttime}',1)
       or to_date(t.certa_af_operate_time) = date_sub('${currenttime}',1))
 --      and t.part_zone = ${part_zone}
 group by certa_comcode
union all

select  'ZHLP_0137'                                       as  quota_code
       ,''                                                as  quota_code_name
       ,date_sub('${currenttime}',1) as  statistic_time
       ,COUNT(1)                                          as  statistic_num
       ,certa_comcode                                     as  comcode
       ,current_timestamp                                      as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where (to_date(t.checkdate) = date_sub('${currenttime}',1)
       or to_date(t.certa_date) = date_sub('${currenttime}',1))
   --    and t.part_zone = ${part_zone}
 group by certa_comcode
union all

select 
    'ZHLP_0138'                                 as  quota_code,
    ''                                          as  quota_code_name,
    to_date(t.gen_siu_time)     as  statistic_time,
    count(1)                                    as  statistic_num,
    certa_comcode                               as  comcode,
    current_timestamp                                as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.gen_siu_time) = date_sub('${currenttime}',1) 
    and t.certa_af_sign = '1'
 --   and t.part_zone = ${part_zone}
 group by 
    certa_comcode, 
    to_date(t.gen_siu_time) 
union all

select 
        'ZHLP_0139'                                       as  quota_code
       ,''                                                as  quota_code_name
       ,date_sub('${currenttime}',1) as  statistic_time
       ,COUNT(1)                                          as  statistic_num
       ,certa_comcode                                     as  comcode
       ,current_timestamp                                      as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.gen_siu_time) = date_sub('${currenttime}',1) 
      and (t.certa_af_sign = '1' or t.check_af_sign = '1')
  --    and t.part_zone = ${part_zone}
 group by certa_comcode
"

# -- 自建反欺诈系统-检出率（定损口径）-【分子】    自建反欺诈系统-检出件数（定损口径）    ZHLP_0140
# -- 自建反欺诈系统-检出件数    自建反欺诈系统-检出件数（定损口径）    ZHLP_0140
# -- 自建反欺诈系统-检出率（定损口径）-【分母】    自建反欺诈系统-已决案件量（定损口径）    ZHLP_0141
# -- 自建反欺诈系统-检出率（查勘定损环节）-【分子】    自建反欺诈系统-检出件数（查勘定损口径）    ZHLP_0142
# -- 自建反欺诈系统-检出件数    自建反欺诈系统-检出件数（查勘定损口径）    ZHLP_0142
# -- 自建反欺诈系统-检出率（查勘定损环节）-【分母】    自建反欺诈系统-已决案件量（查勘定损口径）    ZHLP_0143
query_8="
select 
    'ZHLP_0140'                             as  quota_code,
    ''                                      as  quota_code_name,
    to_date(t.endcasedate)  as  statistic_time,
    count(1)                                as  statistic_num,
    certa_comcode                           as  comcode,
    current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where t.certa_af_sign = '1' --反欺诈触发状态 
    and (t.certa_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
 --   and t.part_zone = ${part_zone}
 group by 
    certa_comcode, 
    to_date(t.endcasedate)
union all

select 
    'ZHLP_0141'                             as  quota_code,
    ''                                      as  quota_code_name,
    to_date(t.endcasedate)  as  statistic_time,
    count(distinct t.registno)                as  statistic_num,
    certa_comcode                           as  comcode,
    current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 inner join ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
  on t.registno = clmbusi_prplriskrespruleinfo.registno
 where t.recancelflag = '0' 
  and clmbusi_prplriskrespruleinfo.dml_type <> 'D'
  and clmbusi_prplriskrespruleinfo.nodetype = 'certa'
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
  --  and t.part_zone = ${part_zone}
 group by 
    certa_comcode, 
    to_date(t.endcasedate)
union all

select 
        'ZHLP_0142'                                       as  quota_code
       ,''                                                as  quota_code_name
       ,date_sub('${currenttime}',1) as  statistic_time
       ,COUNT(1)                                          as  statistic_num
       ,certa_comcode                                     as  comcode
       ,current_timestamp                                      as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.endcasedate) = date_sub('${currenttime}',1)
 and (
    (
    t.certa_af_sign = '1' --反欺诈触发状态  
    and (t.certa_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    )
    or 
    (
    t.check_af_sign = '1' --反欺诈触发状态 
    and (t.check_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
     )
    )
-- and t.part_zone = ${part_zone}
 group by certa_comcode
union all

select 
    'ZHLP_0143'                                        as  quota_code,
    ''                                                 as  quota_code_name,
    date_sub('${currenttime}',1)  as  statistic_time,
    count(distinct t.registno)                                           as  statistic_num,
    certa_comcode                                      as  comcode,
    current_timestamp                                       as  crt_time
 from ${owner_1}.claim_regist_base_info t
 inner join ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
  on t.registno = clmbusi_prplriskrespruleinfo.registno
 where t.recancelflag = '0' 
  and clmbusi_prplriskrespruleinfo.dml_type <> 'D'
  and clmbusi_prplriskrespruleinfo.nodetype in ('certa','check')
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
   -- and t.part_zone = ${part_zone}
 group by 
    certa_comcode
"

# -- 自建反欺诈系统-检出金额    自建反欺诈系统-检出金额（定损口径）    ZHLP_0144
# -- 自建反欺诈系统-检出金额    自建反欺诈系统-检出金额（查勘定损口径）    ZHLP_0145
query_9="
select 
    'ZHLP_0144'                                  as  quota_code
    ,''                                          as  quota_code_name
    ,to_date(t.endcasedate)                      as  statistic_time
    ,sum((case when certa_frand_rl_money > endcase_money then nvl(certa_frand_rl_money, 0) else nvl(endcase_money, 0) end))
                                                 as  statistic_num
    ,certa_comcode                                as  comcode
    ,current_timestamp                            as  crt_time
 from ${owner_1}.claim_regist_base_info t
 where t.certa_af_sign = '1' --反欺诈触发状态 
    and (t.certa_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    and to_date(t.endcasedate) = date_sub('${currenttime}',1)  --结案时间 
  --  and t.part_zone = ${part_zone}
 group by 
    certa_comcode,
    to_date(t.endcasedate) 
union all

select 
     'ZHLP_0145'                                                   as quota_code
    ,''                                                            as quota_code_name
    ,date_sub('${currenttime}',1)                                      as statistic_time
    ,sum(case when (case when  certa_frand_rl_money >=check_frand_rl_money then certa_frand_rl_money else check_frand_rl_money end)>=endcase_money 
           then (case when certa_frand_rl_money >=check_frand_rl_money then certa_frand_rl_money else check_frand_rl_money end)  
     else endcase_money end)                                       as statistic_num
    ,certa_comcode                                                 as comcode
    ,current_timestamp                                             as crt_time
 from ${owner_1}.claim_regist_base_info t
 where to_date(t.endcasedate) = date_sub('${currenttime}',1)
 and (
    (
    t.certa_af_sign = '1' --反欺诈触发状态  
    and (t.certa_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
    )
    or 
    (
    t.check_af_sign = '1' --反欺诈触发状态 
    and (t.check_fraud_flag = '1' or t.rejected_flag = '1') --被标记为欺诈，并且标记为拒赔
     )
    )
 --and t.part_zone = ${part_zone}    
 group by certa_comcode

"

# ----------------------------------------------------------------------------------------------

########################################## 模型类指标信息结果表

query_10="
select 
    a.quota_code
    ,a.quota_code_name
    ,a.statistic_time
    ,a.statistic_num
    ,a.comcode
    ,b.levl_1_cmpn_no                                      as comcode1
    ,b.levl_2_cmpn_no                                      as comcode2
    ,b.levl_3_cmpn_no                                      as comcode3
    ,b.levl_4_cmpn_no                                      as comcode4
    ,b.levl_5_cmpn_no                                      as comcode5
    ,b.levl_6_cmpn_no                                      as comcode6
    ,c.province_code
    ,c.city_code
    ,c.county_code
    ,date_format(a.crt_time, 'yyyy-MM-dd HH:mm:ss') as crt_time
    ,'I'                                                   as  etl_stat_cd
    ,''                                                    as  etl_sys_cd
    ,'CLAIM_QUOTA_MODEL_01.sh'                             as  etl_job
    ,''                                                    as  etl_src
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_inst_dttm
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')  as  etl_upd_dttm
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_zyy_tmp} a
left join ${owner_2}.employee_company_structure_bussiness_A b
    on a.comcode = b.company_no
left join ${owner_2}.dt_t_pub_policy_region_cfg c
    on  b.company_no = c.org_code
"

# 投递表
query_11="
alter table ${tmp_table_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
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
       t1.crt_time,
       'D' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select quota_code,quota_code_name,statistic_time,statistic_num,comcode,comcode1
         ,comcode2,comcode3,comcode4,comcode5,comcode6,province_code,city_code,county_code
         ,crt_time,etl_stat_cd,etl_sys_cd,etl_job,etl_src,etl_inst_dttm,etl_upd_dttm,rowlock 
  from ${table}
  where part_zone = '${part_zone}'
) t1 
left join ${tmp_table_part} t2 
  on t1.quota_code = t2.quota_code 
  and t1.statistic_time = t2.statistic_time 
  and t1.comcode = t2.comcode 
where t2.quota_code is null
union all 
select t1.quota_code,
       t1.quota_code_name,
       t1.statistic_time,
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
       t1.crt_time,
       'I' as etl_stat_cd,
       t1.etl_sys_cd,
       t1.etl_job,
       t1.etl_src,
       t1.etl_inst_dttm,
       t1.etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${tmp_table_part} t1 
"

# 分区结果表

query_12="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert OVERWRITE table ${table} partition(part_zone='$tbdate')
select quota_code,
       quota_code_name,
       statistic_time,
       statistic_num,
       comcode,
       comcode1,
       comcode2,
       comcode3,
       comcode4,
       comcode5,
       comcode6,
       province_code,     --行政区_省代码
       city_code,          --行政区_市代码
       county_code ,             --行政区_区代码
       crt_time,
       etl_stat_cd,
       etl_sys_cd,
       etl_job,
       etl_src,
       etl_inst_dttm,
       etl_upd_dttm,
       rowlock
from ${tmp_table_part}
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

#Shlog "INFO" "query_0-创建临时表"   ${logfile}
#Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"
#
#Shlog "INFO" "ZHLP_0059 生成风险规则数据 到临时表"   ${logfile}
#Insert_Overwrite "${query_6_a}" "${table_zzt_tmp}" "${logfile}" "${source_para}"

#Shlog "INFO" "ZHLP_0060 ZHLP_0062 人伤反嫁接模型数据 到临时表"   ${logfile}
Insert_Overwrite "${query_6_b}" "${table_regist_tmp}" "${logfile}" "${source_para}"

#Shlog "INFO" "指标-ZHLP_0030 当日-自建反欺诈系统-触发件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0029 当日-报案件数（查勘口径）-触发件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0031 当日-自建反欺诈系统-调查件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0035 当日-自建反欺诈系统-检出件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0034 当日-自建反欺诈系统-已决案件量 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0036 当日-自建反欺诈系统-检出金额 数据插入临时表"   ${logfile}
#Insert_Overwrite "${query_1}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

#Shlog "INFO" "指标-ZHLP_0037 当日-锁死规则触发任务数（核损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0210 当日-核损完成任务数（车） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0039 当日-锁死规则触发任务数（触发口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0040 当日-锁死规则初步检出金额 数据插入临时表"   ${logfile}
#Insert_Append "${query_2}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "指标-ZHLP_0041 当日-预警规则触发任务数（核损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0043 当日-A项目-预警规则触发任务数（触发口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0044 当日-A项目-预警规则检出件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0046 当日-A项目预警规则初步检出金额 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0047 当日-A项目预警规则触发总金额 数据插入临时表"   ${logfile}
#Insert_Append "${query_3}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "指标-ZHLP_0049 当日--K项目-触发任务数（核损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0051 当日--K项目-触发任务数（触发口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0052 当日--K项目-检出件数 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0054 当日--K项目-初步检出金额 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0055 当日--K项目-触发总金额 数据插入临时表"   ${logfile}
#Insert_Append "${query_4}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
Shlog "INFO" "指标-ZHLP_0057 当日-人伤反嫁接模型-触发任务数（核损口径） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0209 人伤反嫁接模型-触发率-【分母】 当日-核损通过任务数（人） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0217 自动核损-【分母】             当日-核损通过任务数（人） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0225 当日-人伤反嫁接模型-触发金额（核损口径）"   ${logfile}
Insert_Overwrite "${query_5}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "指标-ZHLP_0059 当日-人伤反嫁接模型-触发任务数（触发口径） 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0060 当日-人伤反嫁接模型-人伤打假金额 数据插入临时表"   ${logfile}
Shlog "INFO" "指标-ZHLP_0062 当日-人伤反嫁接模型-触发高风险结案金额 数据插入临时表"   ${logfile}
Insert_Append "${query_6}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

#Shlog "INFO" "指标-ZHLP_0134 当日-自建反欺诈系统-触发件数（定损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0135 当日-自建反欺诈系统-报案件数（定损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0136 当日-自建反欺诈系统-触发件数（查勘定损口径）数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0137 当日-自建反欺诈系统-报案件数（查勘定损口径）数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0138 当日-自建反欺诈系统-调查件数（定损口径）数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0139 当日-自建反欺诈系统-调查件数（查勘定损口径) 数据插入临时表"   ${logfile}
#Insert_Append "${query_7}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "指标-ZHLP_0140 当日-自建反欺诈系统-检出件数（定损口径） 数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0141 当日-自建反欺诈系统-已决案件量（定损口径）数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0142 当日-自建反欺诈系统-检出件数（查勘定损口径）数据插入临时表"   ${logfile}
#Shlog "INFO" "指标-ZHLP_0143 当日-自建反欺诈系统-已决案件量（查勘定损口径）数据插入临时表"   ${logfile}
#Insert_Append "${query_8}" "${table_zyy_tmp}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "指标-ZHLP_0144 当日-自建反欺诈系统-检出金额（定损口径）数据插入临时表"    ${logfile}
#Shlog "INFO" "指标-ZHLP_0145 当日-自建反欺诈系统-检出金额（查勘定损口径）数据插入临时表"     ${logfile}
#Insert_Append "${query_9}" "${table_zyy_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "指标数据插入分区临时表"   ${logfile}
Insert_Overwrite "${query_10}" "${tmp_table_part}" "${logfile}" "${source_para}"

Shlog "INFO" "指标数据插入投递表"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "指标数据插入分区表"   ${logfile}
Insert_Partition "${query_12}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_01" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_QUOTA_MODEL_01.sh"   ${logfile}
Shlog "INFO" "智慧理赔风险监控与流程监控-模型类基础指标信息数据"   ${logfile}

Refresh_Table "${owner_2}" "${table_zyy_tmp}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################
