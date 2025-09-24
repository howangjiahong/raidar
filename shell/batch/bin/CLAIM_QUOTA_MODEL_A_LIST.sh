#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_A_LIST.sh
#脚本功能:      A、K项目清单
#编写人  :      hebinfeng
#编写日期:      2020-09-22
#修改记录:
# sh CLAIM_QUOTA_MODEL_A_LIST.sh -s 2020-09-17 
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


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_quota_model_a_list_1"
table_tmp_send="${owner_1}.tmp_claim_quota_model_a_list_send"
table="${owner_1}.claim_quota_model_a_list"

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

# 创建临时表
query_0="
create table if not exists ${table_tmp_1}(
     statistic_time                 string  comment '统计时间' 
    ,registno                       string  comment '报案号' 
    ,survey_user_code               string  comment '定损人代码' 
    ,survey_user_name               string  comment '定损人名称' 
    ,verifyenddate                  string  comment '核损通过日期' 
    ,warning_rule_name              string  comment '规则描述' 
    ,licenseno                      string  comment '车牌号' 
    ,mobile                   string       comment '手机号'
    ,lossapprovalid                   string       comment '定损单号'
    ,quota_type                     string  comment '指标分类' 
    ,comcode                        string  comment '所属机构代码' 
    ,comcode1                       string  comment '地区代码' 
    ,comcode2                       string  comment '二级机构代码' 
    ,comcode3                       string  comment '三级机构代码' 
    ,comcode4                       string  comment '四级机构代码' 
    ,comcode5                       string  comment '五级机构代码' 
    ,comcode6                       string  comment '六级机构代码' 
    ,province_code                  string  comment '行政区_省代码' 
    ,city_code                      string  comment '行政区_市代码' 
    ,county_code                    string  comment '行政区_区代码' 
    ,etl_stat_cd                    string  comment '数据状态代码' 
    ,etl_sys_cd                     string  comment '数据来源系统代码' 
    ,etl_job                        string  comment 'Etl脚本名' 
    ,etl_src                        string  comment '源表名' 
    ,etl_inst_dttm                  string  comment '记录插入时间' 
    ,etl_upd_dttm                   string  comment '数据更新时间' 
)
stored as parquet
;

"

# 【A项目-锁死规则触发任务数】清单
query_1="
select 
     date_sub('${currenttime}',1) as statistic_time  
    ,a.registno                     as registno                       -- '报案号' 
    ,a.certa_usercode               as survey_user_code               -- '定损人代码' 
    ,a.certa_username               as survey_user_name               -- '定损人名称' 
    ,a.verifyenddate                as verifyenddate                  -- '核损通过日期' 
    ,a.warning_rule_name            as warning_rule_name              -- '规则描述' 
    ,a.licenseno                    as licenseno                      -- '车牌号' 
    ,a.mobile                         as mobile -- '手机号'
    ,a.lossapprovalid                         as lossapprovalid -- '定损单号'
    ,'2'                            as quota_type                     -- '指标分类' 
    ,b.company_no                   as comcode                        -- '所属机构代码' 
    ,b.levl_1_cmpn_no               as comcode1                       -- '地区代码' 
    ,b.levl_2_cmpn_no               as comcode2                       -- '二级机构代码' 
    ,b.levl_3_cmpn_no               as comcode3                       -- '三级机构代码' 
    ,b.levl_4_cmpn_no               as comcode4                       -- '四级机构代码' 
    ,b.levl_5_cmpn_no               as comcode5                       -- '五级机构代码' 
    ,b.levl_6_cmpn_no               as comcode6                       -- '六级机构代码' 
    ,c.province_code                as province_code                  -- '行政区_省代码' 
    ,c.city_code                    as city_code                      -- '行政区_市代码' 
    ,c.county_code                  as county_code                    -- '行政区_区代码' 
    ,''                             as etl_stat_cd                    -- '数据状态代码' 
    ,''                             as etl_sys_cd                     -- '数据来源系统代码' 
    ,''                             as etl_job                        -- 'Etl脚本名' 
    ,''                             as etl_src                        -- '源表名' 
    ,''                             as etl_inst_dttm                  -- '记录插入时间' 
    ,''                             as etl_upd_dttm                   -- '数据更新时间' 
from  
(
  select 
    a.registno           as registno,         --报案号
    a.licenseno          as licenseno,        --车牌号
    a.lossapprovalid     as lossapprovalid,   --定损单号
    a.lossapprovalcode   as certa_usercode, --定损员代码
    a.username           as certa_username,         --定损员姓名
    a.mobile           as mobile,         --手机号
    a.comcode            as comcode,          --定损员所属机构代码
    a.verifyfinaldate    as verifyenddate,  --核损通过时间
    concat_ws('/',collect_set(a.checklistitem)) as warning_rule_name
    --substr(myconcat(checklistitem), 0, 2000) --锁死规则拼接
  from (
    select distinct 
      prplclaimlossitems.registno, --报案号
      prplcar.licenseno, --车牌号
      prplcarlossapproval.lossapprovalid, --定损单号
      prplcarlossapproval.lossapprovalcode, --定损员代码
      prpduser.username, --定损员姓名
      prpduser.mobile, --手机号
      prpduser.comcode, --定损员所属机构代码
      prplcarlossapproval.verifyfinaldate, --核损通过时间
      concat
        (
          case    when prpllockingrule.checktype = '0' then '触发'
                  when prpllockingrule.checktype = '1' then '被触发'
          end,
          case    when prpllockingrule.checklistitem = '1' then '重复性'
                  when prpllockingrule.checklistitem = '2' then '包含'
                  when prpllockingrule.checklistitem = '3' then '互斥'
                  when prpllockingrule.checklistitem = '4' then '即修且换'
                  when prpllockingrule.checklistitem = '5' then '包含'
          end
        ) as checklistitem
    from ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --理赔涉案车辆标的定核损任务主表
    inner join ch_zjc.clmbusi_prpllockingrule prpllockingrule --一账通锁死规则触发记录表
      on prplcarlossapproval.lossapprovalid = prpllockingrule.lossseqno
    inner join ch_zjc.clmbusi_prplcar prplcar --理赔涉案车辆标的基本信息
      on prplcar.itemid = prplcarlossapproval.itemid
    inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与损失标的关联关系表
      on prplclaimlossitems.itemid = prplcarlossapproval.itemid
    inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
      on prpduser.usercode = prplcarlossapproval.lossapprovalcode
    where prpllockingrule.checktime > 0 --触发条件
      and prpllockingrule.checktype = '0' --主动触发
      and prpllockingrule.checklistitem <> '5' --总成类
      and prpllockingrule.checklistitem <> '1' --重复性
      and prplcarlossapproval.dml_type<>'D'
      and prpllockingrule.dml_type<>'D'
      and prplcar.dml_type<>'D'
      and prplclaimlossitems.dml_type<>'D'
      and prpduser.dml_type<>'D'
--      and to_date(prpllockingrule.operatetimeforhis) = date_sub('${currenttime}',1)  --触发时间
      and prplcarlossapproval.verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存(20210406日新增条件)
      and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --核损通过时间(20210406日由触发时间修改为核损通过时间)
  ) a
  group by 
    a.registno,
    a.licenseno,
    a.lossapprovalid,
    a.lossapprovalcode,
    a.username,
    a.mobile,
    a.comcode,
    a.verifyfinaldate 
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

"

# 【A项目-预警规则触发任务数（触发口径）】清单
query_2="
select 
     date_sub('${currenttime}',1) as statistic_time  
    ,a.registno                     as registno                       -- '报案号' 
    ,a.certa_usercode               as survey_user_code               -- '定损人代码' 
    ,a.certa_username               as survey_user_name               -- '定损人名称' 
    ,a.verifyenddate                as verifyenddate                  -- '核损通过日期' 
    ,a.warning_rule_name            as warning_rule_name              -- '规则描述' 
    ,a.licenseno                    as licenseno                      -- '车牌号' 
    ,a.mobile                         as mobile -- '手机号'
    ,a.lossapprovalid                         as lossapprovalid -- '定损单号'
    ,'1'                            as quota_type                     -- '指标分类' 
    ,b.company_no                   as comcode                        -- '所属机构代码' 
    ,b.levl_1_cmpn_no               as comcode1                       -- '地区代码' 
    ,b.levl_2_cmpn_no               as comcode2                       -- '二级机构代码' 
    ,b.levl_3_cmpn_no               as comcode3                       -- '三级机构代码' 
    ,b.levl_4_cmpn_no               as comcode4                       -- '四级机构代码' 
    ,b.levl_5_cmpn_no               as comcode5                       -- '五级机构代码' 
    ,b.levl_6_cmpn_no               as comcode6                       -- '六级机构代码' 
    ,c.province_code                as province_code                  -- '行政区_省代码' 
    ,c.city_code                    as city_code                      -- '行政区_市代码' 
    ,c.county_code                  as county_code                    -- '行政区_区代码' 
    ,''                             as etl_stat_cd                    -- '数据状态代码' 
    ,''                             as etl_sys_cd                     -- '数据来源系统代码' 
    ,''                             as etl_job                        -- 'Etl脚本名' 
    ,''                             as etl_src                        -- '源表名' 
    ,''                             as etl_inst_dttm                  -- '记录插入时间' 
    ,''                             as etl_upd_dttm                   -- '数据更新时间' 
from  
(
  select 
    a.registno           as registno,         --报案号
    a.licenseno          as licenseno,        --车牌号
    a.lossapprovalid     as lossapprovalid,   --定损单号
    a.lossapprovalcode   as certa_usercode, --定损员代码
    a.username           as certa_username,         --定损员姓名
      a.mobile, --手机号
    a.comcode            as comcode,          --定损员所属机构代码
    a.verifyfinaldate    as verifyenddate,  --核损通过时间
    concat_ws('/',collect_set(a.rulename)) as warning_rule_name
    --substr(myconcat(checklistitem), 0, 2000) --锁死规则拼接
  from (
    select distinct 
      prplclaimlossitems.registno, --报案号
      prplclaimlossitems.licenseno, --车牌号
      prplcarlossapproval.lossapprovalid, --定损单号
      prplcarlossapproval.lossapprovalcode, --定损员代码
      prpduser.username, --定损员姓名
      prpduser.mobile, --定损员姓名
      prpduser.comcode, --定损员所属机构代码
      prplcarlossapproval.verifyfinaldate, --核损通过时间
      prplyizhangtonghis.rulename as rulename
    from ch_zjc.clmbusi_prplyizhangtonghis prplyizhangtonghis--触发预警规则任务
    inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval--车辆定核损任务主表
      on prplyizhangtonghis.lossapprovalid = prplcarlossapproval.lossapprovalid
    inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与涉案标的关联表
      on prplcarlossapproval.itemid = prplclaimlossitems.itemid
    inner join ch_zjc.clmbusi_prpduser prpduser --员工代码表
      on prplcarlossapproval.lossapprovalcode = prpduser.usercode
    where prplyizhangtonghis.dml_type<>'D'
      and prplcarlossapproval.dml_type<>'D'
      and prplclaimlossitems.dml_type<>'D'
      and prpduser.dml_type<>'D'
--      and to_date(prpllockingrule.operatetimeforhis) = date_sub('${currenttime}',1)  --触发时间
      and prplcarlossapproval.verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存(20210406日新增条件)
      and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --核损通过时间(20210406日由触发时间修改为核损通过时间)
  ) a
  group by 
    a.registno,
    a.licenseno,
    a.lossapprovalid,
    a.lossapprovalcode,
    a.username,
    a.mobile,
    a.comcode,
    a.verifyfinaldate 
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code 

"

# 【K项目-触发任务数（触发口径）】清单
query_3="
select 
     date_sub('${currenttime}',1) as statistic_time  
    ,a.registno                     as registno                       -- '报案号' 
    ,a.certa_usercode               as survey_user_code               -- '定损人代码' 
    ,a.certa_username               as survey_user_name               -- '定损人名称' 
    ,a.verifyenddate                as verifyenddate                  -- '核损通过日期' 
    ,a.warning_rule_name            as warning_rule_name              -- '规则描述' 
    ,a.licenseno                    as licenseno                      -- '车牌号' 
    ,a.mobile                         as mobile -- '手机号'
    ,a.lossapprovalid                         as lossapprovalid -- '定损单号'
    ,'3'                            as quota_type                     -- '指标分类' 
    ,b.company_no                   as comcode                        -- '所属机构代码' 
    ,b.levl_1_cmpn_no               as comcode1                       -- '地区代码' 
    ,b.levl_2_cmpn_no               as comcode2                       -- '二级机构代码' 
    ,b.levl_3_cmpn_no               as comcode3                       -- '三级机构代码' 
    ,b.levl_4_cmpn_no               as comcode4                       -- '四级机构代码' 
    ,b.levl_5_cmpn_no               as comcode5                       -- '五级机构代码' 
    ,b.levl_6_cmpn_no               as comcode6                       -- '六级机构代码' 
    ,c.province_code                as province_code                  -- '行政区_省代码' 
    ,c.city_code                    as city_code                      -- '行政区_市代码' 
    ,c.county_code                  as county_code                    -- '行政区_区代码' 
    ,''                             as etl_stat_cd                    -- '数据状态代码' 
    ,''                             as etl_sys_cd                     -- '数据来源系统代码' 
    ,''                             as etl_job                        -- 'Etl脚本名' 
    ,''                             as etl_src                        -- '源表名' 
    ,''                             as etl_inst_dttm                  -- '记录插入时间' 
    ,''                             as etl_upd_dttm                   -- '数据更新时间' 
from  
(
  select 
    a.registno           as registno,         --报案号
    a.actuallicenseno          as licenseno,        --车牌号
    a.lossapprovalid     as lossapprovalid,   --定损单号
    a.lossapprovalcode   as certa_usercode, --定损员代码
    a.username           as certa_username,         --定损员姓名
    a.mobile           as mobile,         --手机号
    a.comcode            as comcode,          --定损员所属机构代码
    a.verifyfinaldate    as verifyenddate,  --核损通过时间
    concat_ws('/',collect_set(a.claimrisk)) as warning_rule_name
    --substr(myconcat(checklistitem), 0, 2000) --锁死规则拼接
  from (
    select distinct 
      prplclaimlossitems.registno, --报案号 
      prplclaimlossitems.actuallicenseno, --车牌号
      prplcarlossapproval.lossapprovalid, --定损单号
      prplcarlossapproval.lossapprovalcode, --定损员代码
      prpduser.username, --定损员姓名
      prpduser.mobile, --手机号
      prpduser.comcode, --定损员所属机构代码
      prplcarlossapproval.verifyfinaldate, --核损通过时间
      clmbusi_prplktmcecheckresulttrack.claimrisk as claimrisk
    from  ch_zjc.clmbusi_prplktmcecheckresulttrack clmbusi_prplktmcecheckresulttrack --凯泰铭检测结果信息
    inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --车辆定核损任务主表
      on clmbusi_prplktmcecheckresulttrack.lossapprovalid = prplcarlossapproval.lossapprovalid
    inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与涉案标的关联表
      on prplcarlossapproval.itemid = prplclaimlossitems.itemid
    inner join ch_zjc.clmbusi_prpduser prpduser --员工代码表 
      on prplcarlossapproval.lossapprovalcode = prpduser.usercode
    where prplcarlossapproval.dml_type <> 'D'
      and prplclaimlossitems.dml_type <> 'D'
      and prpduser.dml_type <> 'D'
      and clmbusi_prplktmcecheckresulttrack.dml_type <> 'D'
      and clmbusi_prplktmcecheckresulttrack.checkresult = 'true'
      and prplcarlossapproval.verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存(20210406日新增条件)
      and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --核损通过时间(20210406日由触发时间修改为核损通过时间)
  ) a
  group by 
    a.registno,
    a.actuallicenseno,
    a.lossapprovalid,
    a.lossapprovalcode,
    a.username,
    a.mobile,
    a.comcode,
    a.verifyfinaldate 
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code 


"

# 数据插入投递表
query_4="
alter table ${table_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.verifyenddate,
      t1.warning_rule_name,
      t1.licenseno,
      t1.mobile,
      t1.lossapprovalid,
      t1.quota_type,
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
      'CLAIM_QUOTA_MODEL_A_LIST.sh' as etl_job,
      t1.etl_src,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select * 
  from ${table} 
  where part_zone = '${part_zone}'
) t1 
left join ${table_tmp_1} t2 
  on t1.quota_type = t2.quota_type 
  and t1.statistic_time = t2.statistic_time 
  and t1.registno = t2.registno 
  and t1.lossapprovalid = t2.lossapprovalid 
where t2.quota_type is null
union all 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.verifyenddate,
      t1.warning_rule_name,
      t1.licenseno,
      t1.mobile,
      t1.lossapprovalid,
      t1.quota_type,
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
      'CLAIM_QUOTA_MODEL_A_LIST.sh' as etl_job,
      t1.etl_src,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
      concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_1} t1 
"

# 数据插入分区表
query_5="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     cast( statistic_time                                         as string)  as statistic_time    
    ,cast( registno                                               as string)  as registno          
    ,cast( survey_user_code                                       as string)  as survey_user_code  
    ,cast( survey_user_name                                       as string)  as survey_user_name  
    ,cast( verifyenddate                                          as string)  as verifyenddate     
    ,substr(cast( warning_rule_name                               as string),1,800)  as warning_rule_name 
    ,cast( licenseno                                              as string)  as licenseno         
    ,cast( mobile                                              as string)  as mobile         --'手机号' 
    ,cast( lossapprovalid                                              as string)  as lossapprovalid         --'定损单号' 
    ,cast( quota_type                                             as string)  as quota_type        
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
    ,cast( 'CLAIM_QUOTA_MODEL_A_LIST.sh'                           as string)  as etl_job           
    ,cast( ''                                                     as string)  as etl_src           
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm     
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm      
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_1}

"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-A项目预警清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-A项目锁死清单数据插入临时表"   ${logfile}
Insert_Append "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-K项目触发清单数据插入临时表"   ${logfile}
Insert_Append "${query_3}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-A、K项目清单清单数据插入投递表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_5-A、K项目清单清单数据插入分区表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_A_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_A_LIST.sh"   ${logfile}
Shlog "INFO" "A、K项目 清单"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


