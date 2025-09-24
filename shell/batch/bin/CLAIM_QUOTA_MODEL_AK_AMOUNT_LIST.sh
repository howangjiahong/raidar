#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh
#脚本功能:      AK项目、自建反欺诈检出金额清单
#编写人  :      hebinfeng
#编写日期:      2020-11-27
#修改记录:
# sh CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh -s 2020-11-26 -e 2020-11-27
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
table_tmp_1="${owner_1}.tmp_claim_quota_model_ak_amount_list_1"
table_tmp_send="${owner_1}.tmp_claim_quota_model_ak_amount_list_send"
table="${owner_1}.claim_quota_model_ak_amount_list"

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



# 【A项目-锁死规则初步检出金额、清单】  1.A项目锁死规则初步检出金额
query_1="
select 
     date_sub('${currenttime}',1) as statistic_time              --'统计时间'
    ,a.registno                   as registno                    --'报案号' 
    ,a.statistic_num              as statistic_num               --'统计值' 
    ,a.survey_user_code           as survey_user_code            --'查勘人代码' 
    ,a.survey_user_name           as survey_user_name            --'查勘人名称' 
    ,a.verifyenddate              as verifyenddate               --'核损通过日期' 
    ,a.warning_rule_name          as warning_rule_name           --'规则描述' 
    ,a.licenseno                  as licenseno                   --'车牌号' 
    ,a.mobile                     as mobile                      --'手机号' 
    ,a.lossapprovalid             as lossapprovalid              --'定损单号' 
    ,'1'                          as quota_type                  --'指标分类' 
    ,a.comcode                    as comcode                     -- '所属机构代码' 
    ,b.levl_1_cmpn_no             as comcode1                    -- '地区代码' 
    ,b.levl_2_cmpn_no             as comcode2                    -- '二级机构代码' 
    ,b.levl_3_cmpn_no             as comcode3                    -- '三级机构代码' 
    ,b.levl_4_cmpn_no             as comcode4                    -- '四级机构代码' 
    ,b.levl_5_cmpn_no             as comcode5                    -- '五级机构代码' 
    ,b.levl_6_cmpn_no             as comcode6                    -- '六级机构代码' 
    ,c.province_code              as province_code               -- '行政区_省代码' 
    ,c.city_code                  as city_code                   -- '行政区_市代码' 
    ,c.county_code                as county_code                 -- '行政区_区代码' 
    ,''                           as etl_stat_cd                 -- '数据状态代码' 
    ,''                           as etl_sys_cd                  -- '数据来源系统代码' 
    ,''                           as etl_job                     -- 'Etl脚本名' 
    ,''                           as etl_src                     -- '源表名' 
    ,''                           as etl_inst_dttm               -- '记录插入时间' 
    ,''                           as etl_upd_dttm                -- '数据更新时间' 
from  
(
select 
 aa.lossapprovalid      --定损单号
 ,aa.registno           --报案号
 ,aa.licenseno          --车牌号
 ,aa.survey_user_code  --定损员代码
 ,aa.survey_user_name  --定损员姓名
 ,aa.comcode            --定损员所属机构代码
 ,aa.mobile             --手机号
 ,aa.verifyenddate  --核损通过时间
 ,sum(aa.statistic_num) as statistic_num -- 最大本地报价
 ,substr(concat_ws('/',collect_set(aa.warning_rule_name)),0,2000)  as warning_rule_name   -- 规则描述
from 
    (select 
      a.lossapprovalid      --定损单号
      ,a.registno           --报案号
      ,a.licenseno          --车牌号
      ,a.lossapprovalcode as survey_user_code  --定损员代码
      ,a.username         as survey_user_name  --定损员姓名
      ,a.comcode            --定损员所属机构代码
      ,a.mobile             --手机号
      ,a.lossitemcode       --配件代码
      ,a.verifyfinaldate  as verifyenddate  --核损通过时间
      ,max(a.losscompanyamount) as statistic_num -- 最大本地报价
      ,substr(concat_ws('/',collect_set(a.rulename)),0,2000)  as warning_rule_name   -- 规则描述
    from (
      select 
        prplcarlossapproval.lossapprovalid    --定损单号
        ,prplclaimlossitems.registno          --报案号
        ,prplclaimlossitems.actuallicenseno  as licenseno  --实际车牌号
        ,prplcarlossapproval.lossapprovalcode --定损员代码
        ,prpduser.username                     --定损员姓名
        ,prpduser.comcode                      --定损员所属机构代码
        ,prpduser.mobile                       --手机号
        ,prpllockingrule.lossitemcode          --配件代码
        ,prpllockingrule.losscompanyamount     -- 本地报价
        ,prplcarlossapproval.verifyfinaldate  --核损通过时间
        ,concat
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
          ) as rulename                         --锁死规则检查项
      from ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --理赔涉案车辆标的定核损任务主表
      inner join ch_zjc.clmbusi_prpllockingrule prpllockingrule --一账通锁死规则触发记录表
        on prplcarlossapproval.lossapprovalid = prpllockingrule.lossseqno
      inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与损失标的关联关系表
        on prplclaimlossitems.itemid = prplcarlossapproval.itemid
      inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
        on prpduser.usercode = prplcarlossapproval.lossapprovalcode
      where prplcarlossapproval.verifyflag in ('1','3') 
        and prpllockingrule.checktime > 0 --触发条件
        and prpllockingrule.checktype = '0' --触发类型:0：触发 ,1：被触发
        and prpllockingrule.checklistitem <> '5' --总成类
        and prpllockingrule.checklistitem <> '1' --重复性
        and prpllockingrule.losscompanyamount > 0 --本地报价
        and prplcarlossapproval.dml_type <> 'D'
        and prpllockingrule.dml_type <> 'D'
        and prplclaimlossitems.dml_type <> 'D'
        and prpduser.dml_type <> 'D'
        and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --触发时间
    ) a
    group by 
      a.lossapprovalid      --定损单号
      ,a.registno           --报案号
      ,a.licenseno          --车牌号
      ,a.lossapprovalcode   --定损员代码
      ,a.username           --定损员姓名
      ,a.comcode            --定损员所属机构代码
      ,a.mobile             --手机号
      ,a.lossitemcode       --配件代码
      ,a.verifyfinaldate    --核损通过时间
  ) aa
group by 
 aa.lossapprovalid      --定损单号
 ,aa.registno           --报案号
 ,aa.licenseno          --车牌号
 ,aa.survey_user_code  --定损员代码
 ,aa.survey_user_name  --定损员姓名
 ,aa.comcode            --定损员所属机构代码
 ,aa.mobile             --手机号
 ,aa.verifyenddate
) a
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code
"

# 【A项目-预警规则初步检出金额、清单】  2.A项目预警规则初步检出金额  -- 20210426 修改 
query_2="
select 
     date_sub('${currenttime}',1) as statistic_time              --'统计时间'
    ,a.registno                   as registno                    --'报案号' 
    ,a.statistic_num              as statistic_num               --'统计值' 
    ,a.survey_user_code           as survey_user_code            --'查勘人代码' 
    ,a.survey_user_name           as survey_user_name            --'查勘人名称' 
    ,a.verifyenddate              as verifyenddate               --'核损通过日期' 
    ,a.warning_rule_name          as warning_rule_name           --'规则描述' 
    ,a.licenseno                  as licenseno                   --'车牌号' 
    ,a.mobile                     as mobile                      --'手机号' 
    ,a.lossapprovalid             as lossapprovalid              --'定损单号' 
    ,'2'                          as quota_type                  --'指标分类' 
    ,a.comcode                    as comcode                     -- '所属机构代码' 
    ,b.levl_1_cmpn_no             as comcode1                    -- '地区代码' 
    ,b.levl_2_cmpn_no             as comcode2                    -- '二级机构代码' 
    ,b.levl_3_cmpn_no             as comcode3                    -- '三级机构代码' 
    ,b.levl_4_cmpn_no             as comcode4                    -- '四级机构代码' 
    ,b.levl_5_cmpn_no             as comcode5                    -- '五级机构代码' 
    ,b.levl_6_cmpn_no             as comcode6                    -- '六级机构代码' 
    ,c.province_code              as province_code               -- '行政区_省代码' 
    ,c.city_code                  as city_code                   -- '行政区_市代码' 
    ,c.county_code                as county_code                 -- '行政区_区代码' 
    ,''                           as etl_stat_cd                 -- '数据状态代码' 
    ,''                           as etl_sys_cd                  -- '数据来源系统代码' 
    ,''                           as etl_job                     -- 'Etl脚本名' 
    ,''                           as etl_src                     -- '源表名' 
    ,''                           as etl_inst_dttm               -- '记录插入时间' 
    ,''                           as etl_upd_dttm                -- '数据更新时间' 
from  
(
  select 
     d.lossapprovalid      --定损单号
    ,d.registno           --报案号
    ,d.licenseno          --车牌号
    ,d.lossapprovalcode as survey_user_code  --定损员代码
    ,d.username         as survey_user_name  --定损员姓名
    ,d.comcode            --定损员所属机构代码
    ,d.mobile             --手机号
    ,d.verifyfinaldate  as verifyenddate  --核损通过时间
    ,(d.firstlossapproval - d.firstsumverifyloss) as statistic_num -- 最大本地报价
    ,substr(concat_ws('/',collect_set(d.rulename)),0,2000)  as warning_rule_name   -- 规则描述
  from ( 
  select  a.lossapprovalid
         ,a.registno
         ,a.licenseno
         ,a.lossapprovalcode
         ,a.username
         ,a.comcode
         ,a.mobile
         ,a.firstlossapproval
         ,a.firstsumverifyloss
         ,a.jiansunflag
         ,t1.rulename
         ,a.verifyfinaldate
    from ( select  a.lossapprovalid
                  ,a.registno
                  ,a.licenseno
                  ,a.lossapprovalcode
                  ,a.username
                  ,a.comcode
                  ,a.mobile
                  ,a.firstlossapproval
                  ,a.firstsumverifyloss
                  ,a.jiansunflag
                  ,a.rulename
                  ,a.verifyfinaldate
          from (
                select  prplyizhangtonghis1.lossapprovalid    --定损单号
                        ,prplclaimlossitems.registno          --报案号
                        ,prplclaimlossitems.actuallicenseno  as licenseno  --实际车牌号
                        ,prplcarlossapproval.lossapprovalcode --定损员代码
                        ,prpduser.username                    --定损员姓名
                        ,prpduser.comcode                     --定损员所属机构代码
                        ,prpduser.mobile                      --手机号
                        ,prplcarlossapproval.firstlossapproval --初次定损金额
                        ,prplcarlossapprovaltrack1.firstsumverifyloss --首次核损通过金额
                        ,case when (prplcarlossapproval.firstlossapproval - prplcarlossapprovaltrack1.firstsumverifyloss) > 0 then '1' else '0' end as jiansunflag --减损标识
                        ,prplyizhangtonghis1.rulename         --规则名称
                        ,prplcarlossapprovaltrack1.verifyfinaldate  --最终核损完成日期
                   from (
                         select 
                                lossapprovalid --定损单id
                                ,rulename --规则名称
                                ,row_number() over(partition by lossapprovalid order by inserttimeforhis desc) rn --排序字段
                           from ch_zjc.clmbusi_prplyizhangtonghis
                           where dml_type<>'D'
                         ) prplyizhangtonghis1 --触发预警规则任务
                
             inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --车辆定核损任务主表
                     on prplyizhangtonghis1.lossapprovalid = prplcarlossapproval.lossapprovalid
             inner join (
                         select lossapprovalid --定损单id
                                ,verifyfinaldate --最终核损完成日期
                                ,sumverifyloss as firstsumverifyloss --核损首次金额
                                ,row_number() over(partition by lossapprovalid order by verifyfinaldate asc) rn --排序字段 日期取最早
                           from ch_zjc.clmbusi_prplcarlossapprovaltrack --车辆定核损任务主表轨迹表
                          where functype = 'CarLossVerify' --车辆核损
                            and dml_type<>'D'
                            and verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存
                        ) prplcarlossapprovaltrack1 --车辆定核损任务主表轨迹表
                      on prplyizhangtonghis1.lossapprovalid = prplcarlossapprovaltrack1.lossapprovalid
              inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与损失标的关联关系表
                      on prplclaimlossitems.itemid = prplcarlossapproval.itemid
              inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
                      on prpduser.usercode = prplcarlossapproval.lossapprovalcode
                   where prplyizhangtonghis1.rn = 1 --取最新一条记录
                     and prplcarlossapproval.verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存
                     and prplcarlossapprovaltrack1.rn = 1 --取最新一条记录
                     and prplcarlossapproval.dml_type<>'D'
                     and prplclaimlossitems.dml_type<>'D'
                     and prpduser.dml_type<>'D'
                     and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --触发时间
                ) a
          where a.jiansunflag = '1'
        ) a
inner join ch_zjc.clmbusi_prplyizhangtonghis t1   -- 新增关联表
        on a.lossapprovalid = t1.lossapprovalid
       and t1.dml_type<>'D'        
    ) d
 group by d.lossapprovalid      --定损单号
         ,d.registno           --报案号
         ,d.licenseno          --车牌号
         ,d.lossapprovalcode  --定损员代码
         ,d.username           --定损员姓名
         ,d.comcode            --定损员所属机构代码
         ,d.mobile             --手机号
         ,d.verifyfinaldate   --核损通过时间
         ,(d.firstlossapproval - d.firstsumverifyloss)         
 ) a  
left join ${owner_1}.employee_company_structure_bussiness_A b
  on a.comcode = b.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg c
  on a.comcode = c.org_code
"

# 【K项目-初步检出金额、清单】  3.K项目初步检出金额
query_3="
with tmp_nbs_prplcarlossktmtrack as (
select aa.id                                                                                    --id
      ,aa.registno                                                                              --报案号
      ,aa.itemid                                                                                --损失标的id
      ,aa.trackid                                                                               --轨迹id
      ,aa.lossapprovalid                                                                        --定损单id
      ,aa.usercode                                                                              --操作员代码	
      ,aa.sumverifyloss                                                                         --核损总金额
      ,aa.rescuefee                                                                             --施救费
      ,aa.inputtime                                                                             --输入时间
      ,aa.inserttimeforhis                                                                      --插入时间
from (
      select 
           a.id                                                                                 --id
           ,a.registno                                                                          --报案号
           ,a.itemid                                                                            --损失标的id
           ,a.trackid                                                                           --轨迹id
           ,a.lossapprovalid                                                                    --定损单id
           ,a.usercode                                                                          --操作员代码	
           ,cast(a.sumverifyloss as double) as sumverifyloss                                    --核损总金额
           ,a.rescuefee                                                                         --施救费
           ,a.inputtime                                                                         --输入时间
           ,a.inserttimeforhis                                                                  --插入时间
           ,row_number() over(partition by a.lossapprovalid order by a.inserttimeforhis asc) rn --排序字段,取每个定损单最早触碰凯泰铭记录
      from ch_zjc.clmbusi_prplcarlossktmtrack a                                                 --凯泰铭交互历史数据表
) aa
where aa.rn = 1
)                                                                                               --1、取每个定损单最早触碰凯泰铭记录
,
tmp_nbs_prplcarlossapprovaltrack_temp as (
select a.lossapprovalid                                                                         --定损单id
      ,a.sumlossapproval                                                                       --特别注意，此处要取定损总金额
      ,a.inserttimeforhis                                                                       --插入时间
from ch_zjc.clmbusi_prplcarlossapprovaltrack a
where a.dml_type <> 'D'
  and a.functype = 'CarLossVerify'                                                              --车辆核损
  and a.lossapprovalid in (select b.lossapprovalid from tmp_nbs_prplcarlossktmtrack b where a.operatetimeforhis >= b.inserttimeforhis)
union
select b.lossapprovalid                                                                         --定损单id
      ,b.sumverifyloss as sumlossapproval                                                       --核损总金额
      ,b.inserttimeforhis                                                                       --插入时间
from tmp_nbs_prplcarlossktmtrack b
)                                                                                               --2、取出从触碰凯泰铭后的定损记录
,
tmp_nbs_prplcarlossapprovaltrack as (
select aa.lossapprovalid                                                                        --定损单id
      ,aa.sumlossapproval                                                                         --核损总金额
      ,aa.inserttimeforhis                                                                      --插入时间
from (
select a.lossapprovalid                                                                         --定损单id
      ,a.sumlossapproval                                                                          --核损总金额
      ,a.inserttimeforhis                                                                       --插入时间
      ,row_number() over(partition by a.lossapprovalid order by a.sumlossapproval desc) rn        --排序字段
from tmp_nbs_prplcarlossapprovaltrack_temp a
) aa
where aa.rn = 1
)

select 
     date_sub('${currenttime}',1) as statistic_time              --'统计时间'
    ,a.registno                   as registno                    --'报案号' 
    ,a.statistic_num              as statistic_num               --'统计值' 
    ,a.survey_user_code           as survey_user_code            --'查勘人代码' 
    ,a.survey_user_name           as survey_user_name            --'查勘人名称' 
    ,a.verifyenddate              as verifyenddate               --'核损通过日期' 
    ,a.warning_rule_name          as warning_rule_name           --'规则描述' 
    ,a.licenseno                  as licenseno                   --'车牌号' 
    ,a.mobile                     as mobile                      --'手机号' 
    ,a.lossapprovalid             as lossapprovalid              --'定损单号' 
    ,'3'                          as quota_type                  --'指标分类' 
    ,a.comcode                    as comcode                     -- '所属机构代码' 
    ,b.levl_1_cmpn_no             as comcode1                    -- '地区代码' 
    ,b.levl_2_cmpn_no             as comcode2                    -- '二级机构代码' 
    ,b.levl_3_cmpn_no             as comcode3                    -- '三级机构代码' 
    ,b.levl_4_cmpn_no             as comcode4                    -- '四级机构代码' 
    ,b.levl_5_cmpn_no             as comcode5                    -- '五级机构代码' 
    ,b.levl_6_cmpn_no             as comcode6                    -- '六级机构代码' 
    ,c.province_code              as province_code               -- '行政区_省代码' 
    ,c.city_code                  as city_code                   -- '行政区_市代码' 
    ,c.county_code                as county_code                 -- '行政区_区代码' 
    ,''                           as etl_stat_cd                 -- '数据状态代码' 
    ,''                           as etl_sys_cd                  -- '数据来源系统代码' 
    ,''                           as etl_job                     -- 'Etl脚本名' 
    ,''                           as etl_src                     -- '源表名' 
    ,''                           as etl_inst_dttm               -- '记录插入时间' 
    ,''                           as etl_upd_dttm                -- '数据更新时间' 
from (
   select a.lossapprovalid
          ,a.registno
          ,a.licenseno
          ,a.survey_user_code
          ,a.survey_user_name
          ,a.comcode
          ,a.mobile
          ,a.verifyenddate
          ,a.statistic_num
          ,substr(concat_ws('/',collect_set(t1.claimrisk)),0,2000)  as warning_rule_name       
   
     from (
           select a.lossapprovalid      --定损单号
                  ,a.registno           --报案号
                  ,a.licenseno          --车牌号
                  ,a.lossapprovalcode as survey_user_code  --定损员代码
                  ,a.username         as survey_user_name  --定损员姓名
                  ,a.comcode            --定损员所属机构代码
                  ,a.mobile             --手机号
                  ,a.verifyfinaldate  as verifyenddate  --核损通过时间
                  ,(a.maxsumlossapproval - a.sumlossapproval) as statistic_num -- 最大本地报价
                  ,a.claimrisk        as warning_rule_name   -- 规则描述
             from (
                   select prplktmcecheckresult.lossapprovalid    --定损单号
                          ,prplclaimlossitems.registno          --报案号
                          ,prplclaimlossitems.actuallicenseno  as licenseno  --实际车牌号
                          ,prplcarlossapproval.lossapprovalcode --定损员代码
                          ,prpduser.username                    --定损员姓名
                          ,prpduser.comcode                     --定损员所属机构代码
                          ,prpduser.mobile                      --手机号
                          ,prplcarlossapprovaltrack.maxsumlossapproval --最大核损总金额
                          ,prplcarlossapproval.sumverifyloss --核损最终的金额
                          ,prplcarlossapproval.sumlossapproval --核损最终的金额
                          ,case when (prplcarlossapprovaltrack.maxsumlossapproval - prplcarlossapproval.sumlossapproval) > 0 then '1' else '0' end as jiansunflag --减损标识
                          ,prplktmcecheckresult.claimrisk         --规则名称
                          ,prplcarlossapproval.verifyfinaldate  --最终核损完成日期
                     from (
                           select lossapprovalid --定损单id
                                  ,checkresult --案件有触发规则 则返回ture 未触发则返回false
                                  ,dml_type
                                  ,claimrisk --规则名称 风险描述
                                  ,vehiclenumber --车牌号
                                  ,row_number() over(partition by lossapprovalid order by operatetimeforhis desc) rn --排序字段
                             from ch_zjc.clmbusi_prplktmcecheckresulttrack
                            where dml_type<>'D'
                              and checkresult = 'true' --案件有触发规则 则返回ture 未触发则返回false
                           ) prplktmcecheckresult --凯泰铭检测结果信息
                 inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --车辆定核损任务主表
                         on prplktmcecheckresult.lossapprovalid = prplcarlossapproval.lossapprovalid
                 inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems   --案件与损失标的关联关系表
                         on prplcarlossapproval.itemid = prplclaimlossitems.itemid
                 inner join (
                              select lossapprovalid --定损单id
                                     ,sumlossapproval as maxsumlossapproval --最大核损总金额
                                     ,inserttimeforhis --插入时间
                                from tmp_nbs_prplcarlossapprovaltrack --最大送检金额(20210315日修改)
                            ) prplcarlossapprovaltrack --车辆定核损任务主表轨迹表
                         on prplktmcecheckresult.lossapprovalid = prplcarlossapprovaltrack.lossapprovalid
                 inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
                         on prpduser.usercode = prplcarlossapproval.lossapprovalcode
                      where prplktmcecheckresult.rn = 1 --取最新一条记录
                        and prplcarlossapproval.verifyflag in ('1', '3') --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损 N无任务存
                        and prplcarlossapproval.dml_type <> 'D'
                        and prplclaimlossitems.dml_type<>'D'
                        and prpduser.dml_type<>'D'
                        and to_date(prplcarlossapproval.verifyfinaldate) = date_sub('${currenttime}',1)  --触发时间
                 ) a
           where a.jiansunflag = '1'
          ) a
    inner join ch_zjc.clmbusi_prplktmcecheckresulttrack t1   -- 新增关联表
            on a.lossapprovalid = t1.lossapprovalid
           and t1.dml_type<>'D'
    group by a.lossapprovalid
             ,a.registno
             ,a.licenseno
             ,a.survey_user_code
             ,a.survey_user_name
             ,a.comcode
             ,a.mobile
             ,a.verifyenddate
             ,a.statistic_num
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
     t1.statistic_time               --'统计时间'
    ,t1.registno                    --'报案号' 
    ,t1.statistic_num               --'统计值' 
    ,t1.survey_user_code            --'查勘人代码' 
    ,t1.survey_user_name            --'查勘人名称' 
    ,t1.verifyenddate               --'核损通过日期' 
    ,t1.warning_rule_name           --'规则描述' 
    ,t1.licenseno                   --'车牌号' 
    ,t1.mobile                      --'手机号' 
    ,t1.lossapprovalid              --'定损单号' 
    ,t1.quota_type                  --'指标分类' 
    ,t1.comcode                     -- '所属机构代码' 
    ,t1.comcode1                    -- '地区代码' 
    ,t1.comcode2                    -- '二级机构代码' 
    ,t1.comcode3                    -- '三级机构代码' 
    ,t1.comcode4                    -- '四级机构代码' 
    ,t1.comcode5                    -- '五级机构代码' 
    ,t1.comcode6                    -- '六级机构代码' 
    ,t1.province_code               -- '行政区_省代码' 
    ,t1.city_code                   -- '行政区_市代码' 
    ,t1.county_code                 -- '行政区_区代码' 
    ,'D' as etl_stat_cd             -- '数据状态代码' 
    ,t1.etl_sys_cd                  -- '数据来源系统代码' 
    ,'CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh' as etl_job                     -- 'Etl脚本名' 
    ,t1.etl_src                     -- '源表名' 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm               -- '记录插入时间' 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm                -- '数据更新时间' 
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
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
     t1.statistic_time               --'统计时间'
    ,t1.registno                    --'报案号' 
    ,t1.statistic_num               --'统计值' 
    ,t1.survey_user_code            --'查勘人代码' 
    ,t1.survey_user_name            --'查勘人名称' 
    ,t1.verifyenddate               --'核损通过日期' 
    ,t1.warning_rule_name           --'规则描述' 
    ,t1.licenseno                   --'车牌号' 
    ,t1.mobile                      --'手机号' 
    ,t1.lossapprovalid              --'定损单号' 
    ,t1.quota_type                  --'指标分类' 
    ,t1.comcode                     -- '所属机构代码' 
    ,t1.comcode1                    -- '地区代码' 
    ,t1.comcode2                    -- '二级机构代码' 
    ,t1.comcode3                    -- '三级机构代码' 
    ,t1.comcode4                    -- '四级机构代码' 
    ,t1.comcode5                    -- '五级机构代码' 
    ,t1.comcode6                    -- '六级机构代码' 
    ,t1.province_code               -- '行政区_省代码' 
    ,t1.city_code                   -- '行政区_市代码' 
    ,t1.county_code                 -- '行政区_区代码' 
    ,'I' as etl_stat_cd                  -- '数据状态代码' 
    ,t1.etl_sys_cd                  -- '数据来源系统代码' 
    ,'CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh' as etl_job                     -- 'Etl脚本名' 
    ,t1.etl_src                     -- '源表名' 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm               -- '记录插入时间' 
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm                -- '数据更新时间' 
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_1} t1 
;
"


# 数据插入分区表
query_5="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select
     cast( statistic_time                                         as string)  as statistic_time    --'统计时间 YYYY-MM-DD' 
    ,cast( registno                                               as string)  as registno          --'报案号' 
    ,cast( statistic_num                                          as string)  as statistic_num          --'统计值' 
    ,cast( survey_user_code                                       as string)  as survey_user_code  --'定损人代码' 
    ,cast( survey_user_name                                       as string)  as survey_user_name  --'定损人名称' 
    ,cast( verifyenddate                                          as string)  as verifyenddate     --'核损通过日期 YYYY-MM-DD HH:MM:SS' 
    ,substr(cast( warning_rule_name                               as string),1,800)  as warning_rule_name 
    ,cast( licenseno                                              as string)  as licenseno         --'车牌号' 
    ,cast( mobile                                                 as string)  as mobile         --'手机号' 
    ,cast( lossapprovalid                                         as string)  as lossapprovalid         --'定损单号' 
    ,cast( quota_type                                             as string)  as quota_type        --'指标分类 1.A项目预警 2.A项目锁死 3.K项目触发' 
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
    ,cast( 'I'                                                    as string)  as etl_stat_cd       --'数据状态代码 D:删除 U:更新 I:插入' 
    ,cast( ''                                                     as string)  as etl_sys_cd        --'数据来源系统代码' 
    ,cast( 'CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh'                           as string)  as etl_job           
    ,cast( ''                                                     as string)  as etl_src           --'源表名' 
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm     --'记录插入时间 YYYY-MM-DD HH:MM:SS' 
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm      --'数据更新时间 YYYY-MM-DD HH:MM:SS' 
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_1}
;
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}


#装配QUERY到SP函数
Shlog "INFO" "query_1-A项目预警-检出金额-清单数据插入临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-A项目锁死-检出金额-清单数据插入临时表"   ${logfile}
Insert_Append "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-K项目触发-检出金额-清单数据插入临时表"   ${logfile}
Insert_Append "${query_3}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-A、K项目-检出金额-清单数据插入投递表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_5-A、K项目-检出金额-清单数据插入分区表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_MODEL_AK_AMOUNT_LIST.sh"   ${logfile}
Shlog "INFO" "AK项目、自建反欺诈检出金额 清单"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


