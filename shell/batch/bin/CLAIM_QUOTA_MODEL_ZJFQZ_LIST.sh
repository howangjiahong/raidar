#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh
#脚本功能:      自建反欺诈清单
#编写人  :      hebinfeng
#编写日期:      2020-09-21
#修改记录:
# sh CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh -s 2020-09-17 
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

owner_1="ch_zyy_zhlp"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_CLAIM_QUOTA_MODEL_ZJFQZ_LIST_1"
table_tmp_2="${owner_1}.tmp_CLAIM_QUOTA_MODEL_ZJFQZ_LIST_2"
table_tmp_3="${owner_1}.tmp_CLAIM_QUOTA_MODEL_ZJFQZ_LIST_3"
table_tmp_4="${owner_1}.tmp_CLAIM_QUOTA_MODEL_ZJFQZ_LIST_4"
table_tmp_send="${owner_1}.tmp_claim_quota_model_zjfqz_list_send"
table="${owner_1}.CLAIM_QUOTA_MODEL_ZJFQZ_LIST"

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

create table  if not exists ${table_tmp_1}(
  claimno                 string
  ,registno                string
  ,policyno                string
  ,classcode               string
  ,riskcode                string
  ,caseno                  string
  ,claimdate               string
  ,indemnityduty           string
  ,indemnitydutyrate       double
  ,feeexchrate             double
  ,feecurrency             string
  ,exrescuefee             double
  ,estiexchrate            double
  ,esticurrency            string
  ,sumestipaid             double
  ,initexchrate            double
  ,initcurrency            string
  ,suminitclaim            double
  ,exchrate                double
  ,currency                string
  ,sumclaim                double
  ,lossexchrate            double
  ,losscurrency            string
  ,sumlossapproval         double
  ,paidexchrate            double
  ,paidcurrency            string
  ,sumpaid                 double
  ,repexchrate             double
  ,repcurrency             string
  ,sumreplevy              double
  ,sumreclaim              double
  ,sumdutypaid             double
  ,sumnodutyfee            double
  ,sumprepaid              double
  ,recoverpay              double
  ,endcasedate             string
  ,endcasercode            string
  ,autoendcase             string
  ,canceldate              string
  ,cancelreason            string
  ,casetype                string
  ,cancelperson            string
  ,cancelphonenumber       string
  ,cancelconnection        string
  ,cancelsource            string
  ,cancelamount            double
  ,cancelexplanation       string
  ,damageflag              string
  ,compensatestatus        string
  ,caseflag                string
  ,demandlosstime          string
  ,lastendcasedate         string
  ,endcaseflag             string
  ,modifyinddutytime       string
  ,lastadjusttime          string
  ,mhandlercode            string
  ,recaseno                double
  ,recaseflag              string
  ,recancelflag            string
  ,autoclaimflag           string
  ,claimstatus             string
  ,remark                  string
  ,manualadjustment        string
  ,claimcode               string
  ,claimname               string
  ,specialfee              double
  ,messageflag             string
  ,claimindemnityduty      string
  ,claimindemnitydutyrate  double
  ,inputtime               string
  ,inserttimeforhis        string
  ,operatetimeforhis       string
  ,refreshestimatesign     string
  ,markdate                string
  ,platformclaimno         string
  ,indemnitytniplanfee     double
  ,indemnityvatplanfee     double
  ,feetniplanfee           double
  ,feevatplanfee           double
  ,recancelno              double
  ,replevynum              double
  ,dml_type                string
  ,datainserttime          string
  ,commit_timestamp        string
  ,orig_etl_jobdate        string
  ,orig_etl_systime        string
)
stored as parquet
;

create table  if not exists ${table_tmp_2}(
  registno            string  comment '报案号'
  ,claimno            string  comment '立案号'
  ,checkercode        string  comment '查勘员工号'
  ,username           string  comment '查勘员姓名'
  ,mobile             string  comment '查勘员电话'
  ,comcode            string  comment '查勘员所属机构代码'
  ,licenseno          string  comment '车牌号码'
  ,damagedatehour     string  comment '出险日期时间'
)
stored as parquet
;
create table  if not exists ${table_tmp_3}(
     statistic_time            string  comment '统计时间'
    ,registno                  string  comment '报案号'
    ,survey_user_code          string  comment '查勘人代码'
    ,survey_user_name          string  comment '查勘人名称'
    ,damagetime                string  comment '出险时间'
    ,warning_rule_name         string  comment '规则描述'
    ,licenseno                 string  comment '车牌号'
    ,mobile                   string       comment '手机号'
    ,quota_type                string  comment '指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,comcode                   string  comment '所属机构代码'
    ,comcode1                  string  comment '地区代码'
    ,comcode2                  string  comment '二级机构代码'
    ,comcode3                  string  comment '三级机构代码'
    ,comcode4                  string  comment '四级机构代码'
    ,comcode5                  string  comment '五级机构代码'
    ,comcode6                  string  comment '六级机构代码'
    ,province_code             string  comment '行政区_省代码'
    ,city_code                 string  comment '行政区_市代码'
    ,county_code               string  comment '行政区_区代码'
    ,etl_stat_cd               string  comment '数据状态代码'
    ,etl_sys_cd                string  comment '数据来源系统代码'
    ,etl_job                   string  comment 'Etl脚本名'
    ,etl_src                   string  comment '源表名'
    ,etl_inst_dttm             string  comment '记录插入时间'
    ,etl_upd_dttm              string  comment '数据更新时间'
)
stored as parquet
;
create table  if not exists ${table_tmp_4}(
     statistic_time            string  comment '统计时间'
    ,registno                  string  comment '报案号'
    ,survey_user_code          string  comment '查勘人代码'
    ,survey_user_name          string  comment '查勘人名称'
    ,damagetime                string  comment '出险时间'
    ,warning_rule_name         string  comment '规则描述'
    ,licenseno                 string  comment '车牌号'
    ,mobile                   string       comment '手机号'
    ,quota_type                string  comment '指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,comcode                   string  comment '所属机构代码'
    ,comcode1                  string  comment '地区代码'
    ,comcode2                  string  comment '二级机构代码'
    ,comcode3                  string  comment '三级机构代码'
    ,comcode4                  string  comment '四级机构代码'
    ,comcode5                  string  comment '五级机构代码'
    ,comcode6                  string  comment '六级机构代码'
    ,province_code             string  comment '行政区_省代码'
    ,city_code                 string  comment '行政区_市代码'
    ,county_code               string  comment '行政区_区代码'
    ,etl_stat_cd               string  comment '数据状态代码'
    ,etl_sys_cd                string  comment '数据来源系统代码'
    ,etl_job                   string  comment 'Etl脚本名'
    ,etl_src                   string  comment '源表名'
    ,etl_inst_dttm             string  comment '记录插入时间'
    ,etl_upd_dttm              string  comment '数据更新时间'
)
stored as parquet
;

"

# 临时表创建   fanqizha_prplclaim
query_1="
select b.* from ch_zjc.clmbusi_prplclaim b  left join
(
select distinct (registno) as registno  from ch_zjc.clmbusi_prplclaim 
 where casetype not in ('0','1','2','3') or recancelflag is not null or casetype is null
) c
on b.registno = c.registno
where c.registno is null

"


# 临时表创建 检出件数 中间临时表创建
query_2="
select 
  registno --报案号
  ,claimno --立案号
  ,checkercode  --查勘员工号
  ,username --查勘员姓名
  ,mobile   --查勘员电话
  ,comcode --查勘员所属机构代码
  ,licenseno --车牌号码
  ,damagedatehour --出险日期时间
from 
(
  select 
    prplclaim.registno --报案号
    ,prplclaim.claimno --立案号
    ,prplaccidentcheck.checkercode  --查勘员工号
    ,prpduser.username --查勘员姓名
    ,prpduser.mobile   --查勘员电话
    ,prpduser.comcode --查勘员所属机构代码
    ,prplaccidentcaserelated.licenseno --车牌号码
    ,concat_ws(' ',substr(prplaccidentinfo.damagestartdate,1,10), prplaccidentinfo.damagestarthour) as damagedatehour --出险日期时间
  from ${table_tmp_1} prplclaim
  inner join 
    (
      select 
        t.registno
        ,t.endcasedate endcasedate
        ,t.recancelflag
        ,t.casetype
        ,row_number() over(partition by t.registno order by t.endcasedate desc
    ) rn
    from  ${table_tmp_1} t
    WHERE T.dml_type<>'D') t1
      on prplclaim.registno=t1.registno
      and t1.rn=1
    inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated --事故案件关联信息表
      on t1.registno = prplaccidentcaserelated.registno
    inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
      on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
    inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck --事故查勘信息基本表
      on prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
    inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
      on prplaccidentcheck.checkercode = prpduser.usercode 
    inner join 
      (
        select registno --报案号
        ,caseflag
        ,fraudrecovermoney as fraudrecovermoney --欺诈挽回金额
        ,row_number() over(partition by registno order by operatetimeforhis desc) rn
        from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
        where dml_type<>'D'
      ) prplfraudriskmain
      on t1.registno = prplfraudriskmain.registno
      and prplfraudriskmain.rn=1
      and prplfraudriskmain.caseflag in ('1', '2') --1欺诈,2疑似欺诈
    where t1.recancelflag is null --剔除重开案件
      and to_date(t1.endcasedate) = date_sub('${currenttime}',1) --理赔反欺诈风险标识主表
      and prplclaim.dml_type<>'D'
      and prplaccidentcaserelated.dml_type<>'D'
      and prplaccidentinfo.dml_type<>'D'
      and prplaccidentcheck.dml_type<>'D'
      and prpduser.dml_type<>'D'
    group by 
      prplclaim.registno  --报案号
      ,prplclaim.claimno --立案号
      ,prplaccidentcheck.checkercode  --查勘员工号
      ,prpduser.username --查勘员姓名
      ,prpduser.mobile   --查勘员电话
      ,prpduser.comcode --查勘员所属机构代码
      ,prplaccidentcaserelated.licenseno --车牌号码
      ,concat_ws(' ',substr(prplaccidentinfo.damagestartdate,1,10), prplaccidentinfo.damagestarthour) --出险日期时间
  union all
  select 
    prplclaim.registno --报案号
    ,prplclaim.claimno --立案号
    ,prplaccidentcheck.checkercode  --查勘员工号
    ,prpduser.username --查勘员姓名
    ,prpduser.mobile   --查勘员电话
    ,prpduser.comcode --查勘员所属机构代码
    ,prplaccidentcaserelated.licenseno --车牌号码
    ,concat_ws(' ',substr(prplaccidentinfo.damagestartdate,1,10), prplaccidentinfo.damagestarthour) as damagedatehour --出险日期时间
  from ${table_tmp_1} prplclaim--案件立案基本信息表
  inner join 
    (
      select 
        t.registno
        ,t.endcasedate endcasedate
        ,t.recancelflag
        ,t.casetype
        ,row_number() over(partition by t.registno order by t.endcasedate desc) rn
      from  ${table_tmp_1} t
      where T.dml_type<>'D'
    ) t1
      on prplclaim.registno=t1.registno
     and t1.rn=1
    inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated --事故案件关联信息表
      on t1.registno = prplaccidentcaserelated.registno
    inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
      on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
    inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck --事故查勘信息基本表
      on  prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
    inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
      on prplaccidentcheck.checkercode = prpduser.usercode
    where t1.casetype in ('0', '1', '3')
      and t1.recancelflag is null --剔除重开案件
      and to_date(t1.endcasedate) = date_sub('${currenttime}',1)
      and prplclaim.dml_type<>'D'
      and prplaccidentcaserelated.dml_type<>'D'
      and prplaccidentinfo.dml_type<>'D'
      and prplaccidentcheck.dml_type<>'D'
      and prpduser.dml_type<>'D'
)t 

"
#【自建反欺诈系统-检出件数】 定损
#  【自建反欺诈系统-检出件数】 查勘
#  【自建反欺诈系统-检出件数】 查勘定损
query_3="
select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                        as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                        as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'5'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    t2.registno    as registno,
    t2.checkercode as survey_user_code,
    t2.username    as survey_user_name,
    t2.mobile      as mobile,
    t2.comcode     as comcode,
    t2.licenseno   as licenseno,
    t2.damagedatehour as damagetime, 
    concat_ws('/',collect_set(t2.rulename)) as warning_rule_name
  from (
    select distinct
      t1.registno --报案号
      ,t1.checkercode  --查勘员工号
      ,t1.username --查勘员姓名
      ,t1.mobile   --查勘员电话
      ,t1.comcode --查勘员所属机构代码
      ,t1.licenseno --车牌号码
      ,t1.damagedatehour --出险日期时间
      ,prplriskrespruleinfo.rulename --规则名称
    from ${table_tmp_2} t1
    inner join ch_zjc.clmbusi_prplriskrespruleinfo prplriskrespruleinfo
      on t1.registno = prplriskrespruleinfo.registno
    where  prplriskrespruleinfo.nodetype = 'certa' --certa定损 check查勘
      and prplriskrespruleinfo.dml_type<>'D'
  ) t2
  group by 
    t2.registno,
    t2.checkercode,
    t2.username,
    t2.mobile,
    t2.comcode,
    t2.licenseno,
    t2.damagedatehour
)a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

union  all 

select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                        as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                        as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'2'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    t2.registno    as registno,
    t2.checkercode as survey_user_code,
    t2.username    as survey_user_name,
    t2.mobile      as mobile,
    t2.comcode     as comcode,
    t2.licenseno   as licenseno,
    t2.damagedatehour as damagetime, 
    concat_ws('/',collect_set(t2.rulename)) as warning_rule_name
  from (
    select distinct
      t1.registno --报案号
      ,t1.checkercode  --查勘员工号
      ,t1.username --查勘员姓名
      ,t1.mobile   --查勘员电话
      ,t1.comcode --查勘员所属机构代码
      ,t1.licenseno --车牌号码
      ,t1.damagedatehour --出险日期时间
      ,prplriskrespruleinfo.rulename --规则名称
    from  ${table_tmp_2} t1
    inner join ch_zjc.clmbusi_prplriskrespruleinfo prplriskrespruleinfo
      on t1.registno = prplriskrespruleinfo.registno
    where  prplriskrespruleinfo.nodetype = 'check' --certa定损 check查勘
      and prplriskrespruleinfo.dml_type<>'D'
  ) t2
  group by 
    t2.registno,
    t2.checkercode,
    t2.username,
    t2.mobile,
    t2.comcode,
    t2.licenseno,
    t2.damagedatehour
)a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

union  all 

select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                        as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                        as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'6'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    t2.registno    as registno,
    t2.checkercode as survey_user_code,
    t2.username    as survey_user_name,
    t2.mobile      as mobile,
    t2.comcode     as comcode,
    t2.licenseno   as licenseno,
    t2.damagedatehour as damagetime, 
    concat_ws('/',collect_set(t2.rulename)) as warning_rule_name
  from (
    select distinct
      t1.registno --报案号
      ,t1.checkercode  --查勘员工号
      ,t1.username --查勘员姓名
      ,t1.mobile   --查勘员电话
      ,t1.comcode --查勘员所属机构代码
      ,t1.licenseno --车牌号码
      ,t1.damagedatehour --出险日期时间
      ,prplriskrespruleinfo.rulename --规则名称
    from  ${table_tmp_2} t1
    inner join ch_zjc.clmbusi_prplriskrespruleinfo prplriskrespruleinfo
      on t1.registno = prplriskrespruleinfo.registno
    where  prplriskrespruleinfo.nodetype in ('check','certa') --certa定损 check查勘
      and prplriskrespruleinfo.dml_type<>'D'
  ) t2
  group by 
    t2.registno,
    t2.checkercode,
    t2.username,
    t2.mobile,
    t2.comcode,
    t2.licenseno,
    t2.damagedatehour
)a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

"
#  【自建反欺诈系统-触发件数】 查勘
#  【自建反欺诈系统-触发件数】 定损
#  【自建反欺诈系统-触发件数】 查勘定损
query_4="
select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                       as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                       as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'1'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    registno          as registno ,    --报案号
    licenseno         as licenseno, --车牌号码
    checkercode       as survey_user_code, --查勘员工号
    username          as survey_user_name, --查勘员姓名
    mobile            as mobile,   --查勘员手机号
    comcode           as comcode, --查勘员所属机构代码
    damagedatehour    as damagetime, --出险日期时间
    concat_ws('/',collect_set(a.rulename)) as warning_rule_name --规则名称
    --max(rulename) as rulename --规则名称
  from 
  (
    select distinct
      clmbusi_prplriskrespruleinfo.registno --报案号
      ,clmbusi_prplaccidentcheck.checkercode --查勘员工号
      ,clmbusi_prpduser.username --查勘员姓名
      ,clmbusi_prpduser.mobile --查勘员手机号
      ,clmbusi_prpduser.comcode --查勘员所属机构代码
      ,clmbusi_prplaccidentcaserelated.licenseno --车牌号码
      ,concat_ws(' ',substr(clmbusi_prplaccidentinfo.damagestartdate,1,10),clmbusi_prplaccidentinfo.damagestarthour) as damagedatehour --出险日期时间
      ,clmbusi_prplriskrespruleinfo.rulename --规则名称
    from 
    (
      select 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      from ch_zjc.clmbusi_prplriskrespruleinfo clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      where clmbusi_prplriskrespruleinfo.nodetype = 'check' --查勘定损
        and to_date(clmbusi_prplriskrespruleinfo.operatetimeforhis) = date_sub('${currenttime}',1) --触发日期
        and dml_type<>'D'
      group by 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      ) clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      inner join ch_zjc.clmbusi_prplaccidentcaserelated --事故案件关联信息表
        on clmbusi_prplriskrespruleinfo.registno = clmbusi_prplaccidentcaserelated.registno
      inner join ch_zjc.clmbusi_prplaccidentcheck --事故查勘信息基本表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentcheck.accidentno
      inner join ch_zjc.clmbusi_prplaccidentinfo --事故信息表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentinfo.accidentno
      inner join ch_zjc.clmbusi_prpduser --员工代码表
        on clmbusi_prplaccidentcheck.checkercode = clmbusi_prpduser.usercode
      where clmbusi_prplaccidentcaserelated.dml_type<>'D'
        and clmbusi_prplaccidentcheck.dml_type<>'D'
        and clmbusi_prplaccidentinfo.dml_type<>'D'
        and clmbusi_prpduser.dml_type<>'D'
  ) a
  group by 
    registno,
    licenseno,
    checkercode,
    username,
    mobile,
    comcode,
    damagedatehour
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

union  all 

select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                       as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                       as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'3'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    registno          as registno ,    --报案号
    licenseno         as licenseno, --车牌号码
    checkercode       as survey_user_code, --查勘员工号
    username          as survey_user_name, --查勘员姓名
    mobile            as mobile,   --查勘员手机号
    comcode           as comcode, --查勘员所属机构代码
    damagedatehour    as damagetime, --出险日期时间
    concat_ws('/',collect_set(a.rulename)) as warning_rule_name --规则名称
    --max(rulename) as rulename --规则名称
  from 
  (
    select distinct
      clmbusi_prplriskrespruleinfo.registno --报案号
      ,clmbusi_prplaccidentcheck.checkercode --查勘员工号
      ,clmbusi_prpduser.username --查勘员姓名
      ,clmbusi_prpduser.mobile --查勘员手机号
      ,clmbusi_prpduser.comcode --查勘员所属机构代码
      ,clmbusi_prplaccidentcaserelated.licenseno --车牌号码
      ,concat_ws(' ',substr(clmbusi_prplaccidentinfo.damagestartdate,1,10),clmbusi_prplaccidentinfo.damagestarthour) as damagedatehour --出险日期时间
      ,clmbusi_prplriskrespruleinfo.rulename --规则名称
    from 
    (
      select 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      from ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      where clmbusi_prplriskrespruleinfo.nodetype = 'certa' --查勘定损
        and to_date(clmbusi_prplriskrespruleinfo.operatetimeforhis) = date_sub('${currenttime}',1) --触发日期
        and dml_type<>'D'
      group by 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      ) clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      inner join ch_zjc.clmbusi_prplaccidentcaserelated --事故案件关联信息表
        on clmbusi_prplriskrespruleinfo.registno = clmbusi_prplaccidentcaserelated.registno
      inner join ch_zjc.clmbusi_prplaccidentcheck --事故查勘信息基本表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentcheck.accidentno
      inner join ch_zjc.clmbusi_prplaccidentinfo --事故信息表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentinfo.accidentno
      inner join ch_zjc.clmbusi_prpduser --员工代码表
        on clmbusi_prplaccidentcheck.checkercode = clmbusi_prpduser.usercode
      where clmbusi_prplaccidentcaserelated.dml_type<>'D'
        and clmbusi_prplaccidentcheck.dml_type<>'D'
        and clmbusi_prplaccidentinfo.dml_type<>'D'
        and clmbusi_prpduser.dml_type<>'D'
  ) a
  group by 
    registno,
    licenseno,
    checkercode,
    username,
    mobile,
    comcode,
    damagedatehour
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

union  all 

select 
     date_sub('${currenttime}',1)           as statistic_time    --'统计时间'
    ,a.registno                                                as registno          --'报案号'
    ,a.survey_user_code                                       as survey_user_code  --'查勘人代码'
    ,a.survey_user_name                                       as survey_user_name  --'查勘人名称'
    ,a.damagetime                                             as damagetime        --'出险时间'
    ,a.warning_rule_name                                       as warning_rule_name --'规则描述'
    ,a.licenseno                                               as licenseno         --'车牌号'
    ,a.mobile                                                  as mobile         --'手机号'
    ,'4'                                                       as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,b.company_no                                              as comcode           --'所属机构代码'
    ,b.levl_1_cmpn_no                                          as comcode1          --'地区代码'
    ,b.levl_2_cmpn_no                                          as comcode2          --'二级机构代码'
    ,b.levl_3_cmpn_no                                          as comcode3          --'三级机构代码'
    ,b.levl_4_cmpn_no                                          as comcode4          --'四级机构代码'
    ,b.levl_5_cmpn_no                                          as comcode5          --'五级机构代码'
    ,b.levl_6_cmpn_no                                          as comcode6          --'六级机构代码'
    ,c.province_code                                           as province_code     --'行政区_省代码'
    ,c.city_code                                               as city_code         --'行政区_市代码'
    ,c.county_code                                             as county_code       --'行政区_区代码'
    ,''                                                        as etl_stat_cd       --'数据状态代码'
    ,''                                                        as etl_sys_cd        --'数据来源系统代码'
    ,''                                                        as etl_job           --'Etl脚本名'
    ,''                                                        as etl_src           --'源表名'
    ,''                                                        as etl_inst_dttm     --'记录插入时间'
    ,''                                                        as etl_upd_dttm      --'数据更新时间'
from  (
  select 
    registno          as registno ,    --报案号
    licenseno         as licenseno, --车牌号码
    checkercode       as survey_user_code, --查勘员工号
    username          as survey_user_name, --查勘员姓名
    mobile            as mobile,   --查勘员手机号
    comcode           as comcode, --查勘员所属机构代码
    damagedatehour    as damagetime, --出险日期时间
    concat_ws('/',collect_set(a.rulename)) as warning_rule_name --规则名称
    --max(rulename) as rulename --规则名称
  from 
  (
    select distinct
      clmbusi_prplriskrespruleinfo.registno --报案号
      ,clmbusi_prplaccidentcheck.checkercode --查勘员工号
      ,clmbusi_prpduser.username --查勘员姓名
      ,clmbusi_prpduser.mobile --查勘员手机号
      ,clmbusi_prpduser.comcode --查勘员所属机构代码
      ,clmbusi_prplaccidentcaserelated.licenseno --车牌号码
      ,concat_ws(' ',substr(clmbusi_prplaccidentinfo.damagestartdate,1,10),clmbusi_prplaccidentinfo.damagestarthour) as damagedatehour --出险日期时间
      ,clmbusi_prplriskrespruleinfo.rulename --规则名称
    from 
    (
      select 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      from ch_zjc.clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      where clmbusi_prplriskrespruleinfo.nodetype in ('check','certa') --查勘定损
        and to_date(clmbusi_prplriskrespruleinfo.operatetimeforhis) = date_sub('${currenttime}',1) --触发日期
        and dml_type<>'D'
      group by 
        clmbusi_prplriskrespruleinfo.registno, --报案号
        clmbusi_prplriskrespruleinfo.rulename, --规则名称
        clmbusi_prplriskrespruleinfo.nodetype --节点
      ) clmbusi_prplriskrespruleinfo --反欺诈风险结果规则信息表
      inner join ch_zjc.clmbusi_prplaccidentcaserelated --事故案件关联信息表
        on clmbusi_prplriskrespruleinfo.registno = clmbusi_prplaccidentcaserelated.registno
      inner join ch_zjc.clmbusi_prplaccidentcheck --事故查勘信息基本表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentcheck.accidentno
      inner join ch_zjc.clmbusi_prplaccidentinfo --事故信息表
        on clmbusi_prplaccidentcaserelated.accidentno = clmbusi_prplaccidentinfo.accidentno
      inner join ch_zjc.clmbusi_prpduser --员工代码表
        on clmbusi_prplaccidentcheck.checkercode = clmbusi_prpduser.usercode
      where clmbusi_prplaccidentcaserelated.dml_type<>'D'
        and clmbusi_prplaccidentcheck.dml_type<>'D'
        and clmbusi_prplaccidentinfo.dml_type<>'D'
        and clmbusi_prpduser.dml_type<>'D'
  ) a
  group by 
    registno,
    licenseno,
    checkercode,
    username,
    mobile,
    comcode,
    damagedatehour
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code

"


# 投递表
query_5="
alter table ${table_tmp_send} drop if exists partition(part_zone='${delete_part_zone}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.damagetime,
      t1.warning_rule_name,
      t1.licenseno,
      t1.mobile,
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
      'CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh' as etl_job,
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
left join (
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_3}
  union all 
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_4}

) t2 
  on t1.quota_type = t2.quota_type 
  and t1.statistic_time = t2.statistic_time 
  and t1.registno = t2.registno 
where t2.registno is null
union all 
select 
      t1.statistic_time,
      t1.registno,
      t1.survey_user_code,
      t1.survey_user_name,
      t1.damagetime,
      t1.warning_rule_name,
      t1.licenseno,
      t1.mobile,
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
      'CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh' as etl_job,
      t1.etl_src,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm,
      date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm,
      concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_3}
  union all 
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_4}
) t1 
;
"

#  结果表
query_6="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     cast( statistic_time                                         as string)  as statistic_time    --'统计时间'
    ,cast( registno                                               as string)  as registno          --'报案号'
    ,cast( survey_user_code                                       as string)  as survey_user_code  --'查勘人代码'
    ,cast( survey_user_name                                       as string)  as survey_user_name  --'查勘人名称'
    ,cast( damagetime                                             as string)  as damagetime        --'出险时间'
    ,substr(cast( warning_rule_name                        as string),1,800)  as warning_rule_name -- '规则描述'
    ,cast( licenseno                                              as string)  as licenseno         --'车牌号'
    ,cast( mobile                                              as string)  as mobile         --'手机号'
    ,cast( quota_type                                             as string)  as quota_type        --'指标分类 1.触发件数(查勘) 2.检出件数(查勘) 3.触发件数(定损) 4.触发件数(查勘定损) 5.检出件数(定损) 6.检出件数(查勘定损)'
    ,cast( comcode                                                as string)  as comcode           --'所属机构代码'
    ,cast( comcode1                                               as string)  as comcode1          --'地区代码'
    ,cast( comcode2                                               as string)  as comcode2          --'二级机构代码'
    ,cast( comcode3                                               as string)  as comcode3          --'三级机构代码'
    ,cast( comcode4                                               as string)  as comcode4          --'四级机构代码'
    ,cast( comcode5                                               as string)  as comcode5          --'五级机构代码'
    ,cast( comcode6                                               as string)  as comcode6          --'六级机构代码'
    ,cast( province_code                                          as string)  as province_code     --'行政区_省代码'
    ,cast( city_code                                              as string)  as city_code         --'行政区_市代码'
    ,cast( county_code                                            as string)  as county_code       --'行政区_区代码'
    ,cast( 'I'                                                    as string)  as etl_stat_cd       --'数据状态代码'
    ,cast( ''                                                     as string)  as etl_sys_cd        --'数据来源系统代码'
    ,cast( 'CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh'            as string)  as etl_job           --'Etl脚本名'
    ,cast( ''                                                     as string)  as etl_src           --'源表名'
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm     --'记录插入时间'
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm      --'数据更新时间'
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_3}
  union all 
  select statistic_time ,registno ,survey_user_code ,survey_user_name ,damagetime ,warning_rule_name ,licenseno ,mobile ,quota_type ,comcode ,comcode1 ,comcode2 ,comcode3 ,comcode4 ,comcode5 ,comcode6 ,province_code ,city_code ,county_code ,etl_stat_cd ,etl_sys_cd ,etl_job ,etl_src ,etl_inst_dttm ,etl_upd_dttm
   from ${table_tmp_4}
)t

;

"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-临时表创建   fanqizha_prplclaim   "   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-临时表创建 检出件数 中间临时表创建"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-【自建反欺诈系统-检出件数】 查勘"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_3}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-【自建反欺诈系统-触发件数】 查勘定损"   ${logfile}
Insert_Overwrite "${query_4}" "${table_tmp_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-自建反欺诈清单插入投递表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_6-自建反欺诈清单插入分区表"   ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_ZJFQZ_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_ZJFQZ_LIST.sh"   ${logfile}
Shlog "INFO" "自建反欺诈清单"   ${logfile}



Refresh_Table "${owner_1}" "${table}" "${logfile}"



endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

