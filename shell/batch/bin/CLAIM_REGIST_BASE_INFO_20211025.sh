#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_REGIST_BASE_INFO.sh
#脚本功能:      宽表-案件基本信息-宽表生成逻辑
#编写人  :      hebinfeng
#编写日期:      2020-09-21
#修改记录:      2021-02-01  base_info 脚本改造 1、CLAIM_REGIST_BASE_INFO 新增字段 2、新增临时表
# sh CLAIM_REGIST_BASE_INFO.sh -s 2021-02-07 -e 2021-02-08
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
ACTION="inc"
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
        elif [ "$1" = "-ac" ]
        then
                shift 1
                ACTION="$1"
        else
                Usage
    fi
        shift 1
done

UNION=""
if [ "${ACTION}" = "all" ]
then UNION="--"
fi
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
twodaysago=`date -d "$v_end_date -2 day" +%Y%m%d`

part_zone=${v_end_date//-/}
part_zone_yesterday=${v_beg_date//-/}
currenttime=${v_end_date}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_2="${owner_1}.tmp_claim_regist_base_info_2"
table_tmp_4="${owner_1}.tmp_claim_regist_base_info_4"
table_tmp_5="${owner_1}.tmp_claim_regist_base_info_5"
table_tmp_6="${owner_1}.tmp_claim_regist_base_info_6"
table_tmp_8="${owner_1}.tmp_claim_regist_base_info_8"
table_tmp_9="${owner_1}.tmp_claim_regist_base_info_9"
table_tmp_10="${owner_2}.tmp_lm_fanqizha_prplclaim"

table_tmp_02_03="${owner_1}.tmp_claim_regist_base_info_02_03"
table_tmp_02_04="${owner_1}.tmp_claim_regist_base_info_02_04"
table_tmp_02_09="${owner_1}.tmp_claim_regist_base_info_02_09"
table_tmp_02_10="${owner_1}.tmp_claim_regist_base_info_02_10"

# 插入临时表(风险审核一般调查数据)
table_tmp_11="${owner_1}.tmp_claim_regist_base_info_10"
# 插入临时表(发起风险审核基础数据)
table_tmp_12="${owner_1}.tmp_claim_regist_base_info_11"
table_tmp_13="${owner_1}.tmp_claim_regist_base_info_12"
# 2021-02-01 新增临时表
table_tmp_20="${owner_1}.tmp_claim_regist_base_info_20"
table_tmp_21="${owner_1}.tmp_claim_regist_base_info_21"
table_tmp_22="${owner_1}.tmp_claim_regist_base_info_22"

table="${owner_1}.claim_regist_base_info"
table_inc="${owner_1}.tmp_claim_regist_base_info_inc"
table_all="${owner_1}.tmp_claim_regist_base_info_all"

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
# 插入字段-案件号 查勘结束时间 线上案件成功率 到临时中间表
# table_tmp_4   ${owner_1}.tmp_claim_regist_base_info_4
query_1="
select
     a.registno                      as registno
    ,a.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from
(
    select
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where lower(taskcatalog) = 'carlossapproval'   --'2021-03-30, 原taskcatalog = 'Check'修改为 taskcatalog = 'carlossapproval'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) a
inner join (select registno --报案号
              ,endtime --任务结束时间
              ,comcode --承保机构
              ,isphonestraight --是否电话直赔 0否 1是
              ,row_number() over(partition by registno order by endtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_task --工作流任务表
         where lower(taskcatalog) = 'schedule' --调度
         and isphonestraight = '1' --是否电话直赔 0否 1是
         and businessstatus = '2'
         and endtime is not null
         and endtime <> ''
        and dml_type<>'D'
        ) clmbusi_t_edf_taskb --工作流任务表(20210401新增调度环节为线上条件)
 on a.registno =clmbusi_t_edf_taskb.registno
where a.rn = 1 and clmbusi_t_edf_taskb.rn = 1
union
select
     b.registno                      as registno
    ,b.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from
(
    select
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where lower(taskcatalog) = 'carlossapproval'  --'2021-03-30, 原taskcatalog = 'Check'修改为 taskcatalog = 'carlossapproval'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) b
 inner join (select registno --报案号
              ,endtime --任务结束时间
              ,comcode --承保机构
              ,isphonestraight --是否电话直赔 0否 1是
              ,row_number() over(partition by registno order by endtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_taskhis --工作流任务表
         where lower(taskcatalog) = 'schedule' --调度
         and isphonestraight = '1' --是否电话直赔 0否 1是
         and businessstatus = '2'
         and endtime is not null
         and endtime <> ''
        and dml_type<>'D'
        ) clmbusi_t_edf_taskhisb --工作流任务表(20210401新增调度环节为线上条件)
on b.registno = clmbusi_t_edf_taskhisb.registno
where b.rn = 1 and clmbusi_t_edf_taskhisb.rn = 1
"


# 插入字段-案件号 查勘结束时间 移动APP查勘使用率 到临时中间表
# table_tmp_9   ${owner_1}.tmp_claim_regist_base_info_9
query_2="
select
     a.registno                      as registno
    ,a.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from
(
    select
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by createtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where taskcatalog = 'Check'
        and dml_type != 'D'
) a
where a.rn = 1
union
select
     b.registno                      as registno
    ,b.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from
(
    select
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by createtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Check'
        and dml_type != 'D'
) b
where b.rn = 1

"

# 插入字段-案件号 查勘调度时间 到临时中间表
# table_tmp_5   ${owner_1}.tmp_claim_regist_base_info_5
query_3="
select
     a.registno                         as registno
    ,a.check_schedule_endtime           as check_schedule_endtime
    ,a.check_schedule_phone_straight    as check_schedule_phone_straight
from
(
    select
         registno as registno
        ,endtime  as check_schedule_endtime
        ,isphonestraight as check_schedule_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where taskcatalog = 'Schedule'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) a
where a.rn = 1
union
select
     b.registno                         as registno
    ,b.check_schedule_endtime           as check_schedule_endtime
    ,b.check_schedule_phone_straight    as check_schedule_phone_straight
from
(
    select
         registno as registno
        ,endtime  as check_schedule_endtime
        ,isphonestraight as check_schedule_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Schedule'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) b
where b.rn = 1

"

# 插入字段-案件号 查勘调度时间 到临时中间表
# table_tmp_8   ${owner_1}.tmp_claim_regist_base_info_8
query_4="
select  a.registno                                as registno
        ,a.check_schedule_stint_endtime           as check_schedule_stint_endtime
  from (
        select  registno as registno
                ,endtime  as check_schedule_stint_endtime
                ,row_number() over(partition by registno order by endtime desc) rn
          from ch_zjc.clmbusi_t_edf_task
         where taskcatalog = 'Schedule'
           and businessstatus = '2'
           and dml_type != 'D'
        ) a
where a.rn = 1
union
select b.registno                         as registno
       ,b.check_schedule_stint_endtime    as check_schedule_stint_endtime
from
(
    select
         registno as registno
        ,endtime  as check_schedule_stint_endtime
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Schedule'
        and businessstatus = '2'
        and dml_type != 'D'
) b
where b.rn = 1
"

# 风险审核一般调查数据
query_5="
select   t.registno              as   registno
         ,t.createtime           as   createtime
         ,t.endtime              as   endtime
         ,t.tasktype             as   tasktype
         ,t.inbox                as   inbox
 from   (
          select  t1.registno             as   registno
                  ,t1.createtime          as   createtime
                  ,t1.endtime             as   endtime
                  ,t1.tasktype            as   tasktype
                  ,t1.inbox               as   inbox
            from  (
                   select  registno --报案号
                           ,createtime --任务创建时间
                           ,endtime --任务结束时间
                           ,tasktype --任务类型 分公司一级风险审核:branchriskaudit 风险审核SIU调查:riskauditsiusurvey 风险审核一般调查:riskauditnormalsurvey
                           ,inbox --任务处理人工号
                           ,row_number() over(partition by registno,tasktype order by createtime desc) rn --排序字段，取最新一条记录
                     from  ch_zjc.clmbusi_t_edf_task --工作流任务表
                    where  lower(tasktype) in ('branchriskaudit','riskauditsiusurvey','riskauditnormalsurvey') --分公司一级风险审核、风险审核SIU调查、风险审核一般调查
                      and  dml_type <> 'D'
                  ) t1
          where  t1.rn = 1

          union

          select t2.registno               as   registno       --报案号
                 ,t2.createtime            as   createtime     --任务创建时间
                 ,t2.endtime               as   endtime        --任务结束时间
                 ,t2.tasktype              as   tasktype       --任务类型
                 ,t2.inbox                 as   inbox          --任务处理人工号
           from  (
                  select registno --报案号
                         ,createtime --任务创建时间
                         ,endtime --任务结束时间
                         ,tasktype --任务类型 分公司一级风险审核:branchriskaudit 风险审核SIU调查:riskauditsiusurvey 风险审核一般调查:riskauditnormalsurvey
                         ,inbox --任务处理人工号
                         ,row_number() over(partition by registno,tasktype order by createtime desc) rn --排序字段，取最新一条记录
                   from  ch_zjc.clmbusi_t_edf_taskhis --工作流任务归档表
                  where  lower(tasktype) in ('branchriskaudit','riskauditsiusurvey','riskauditnormalsurvey') --分公司一级风险审核、风险审核SIU调查、风险审核一般调查
                    and  dml_type <> 'D'
                 ) t2
          where t2.rn = 1 ) t
"

query_6="
insert overwrite table ${owner_1}.tmp_claim_regist_base_info_20
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype    --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno    --重开赔案次数
from ch_zjc.clmbusi_prplclaim a --立案表
left join (select b.registno
             from ch_zjc.clmbusi_prplclaim b
            where b.dml_type <> 'D'
              and (b.endcasedate is null or b.endcasedate = '')) c
       on a.registno = c.registno
   where a.dml_type <> 'D'
      and c.registno is null;

insert overwrite table ${owner_1}.tmp_claim_regist_base_info_21
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
  from ${owner_1}.tmp_claim_regist_base_info_20 a --整案结案
left join  (select b.registno
              from ${owner_1}.tmp_claim_regist_base_info_20 b
        inner join ( select c.registno
                       from ${owner_1}.tmp_claim_regist_base_info_20 c
                   group by c.registno
                      having count(c.registno) > 1
                    ) d
                on b.registno = d.registno
             where b.casetype not in ('0', '1', '3')
            ) b
      on  a.registno = b.registno  --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
     where b.registno is null
union
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
  from ${owner_1}.tmp_claim_regist_base_info_20 a --整案结案
 inner join  (select b.registno
               from ${owner_1}.tmp_claim_regist_base_info_20 b
         inner join ( select c.registno
                        from ${owner_1}.tmp_claim_regist_base_info_20 c
                    group by c.registno
                      having count(c.registno) = 1
                    ) d
                 on b.registno = d.registno
              where b.casetype  in ('0', '1', '3')
            ) b
      on  a.registno = b.registno; --报案仅一个立案号


--2.3 剔除重开案件数据
insert overwrite table ${owner_1}.tmp_claim_regist_base_info_22
select a.registno --报案号
      ,a.claimno --立案号
      ,a.sumclaim --总估损金额
from ${owner_1}.tmp_claim_regist_base_info_21 a --整案结案
inner join  (select b.registno
               from ${owner_1}.tmp_claim_regist_base_info_21 b
              where (b.recaseno is null or b.recaseno = 0)) c
        on a.registno = c.registno
    where a.casetype in ('0','1', '3')
  group by a.registno
           ,a.claimno
           ,a.sumclaim;

insert overwrite table ${table_tmp_12}
select  t1.registno                 as registno       --报案号
        ,max(t1.checkercode)        as checkercode    --查勘员工号
        ,max(t1.username)           as username       --查勘员姓名
        ,max(t1.mobile)             as mobile         --手机号
        ,max(t1.comcode)            as comcode        --查勘员归属机构代码
        ,max(t1.Estimt_Loss_amt)    as Estimt_Loss_amt  --总估损金额
        ,max(t1.flag)               as flag           --是否立案（1 为立案）
  from  (
  select t1.registno       as   registno
       ,''               as   checkercode
       ,''               as   username
       ,''               as   mobile
       ,''               as   comcode
       ,sum(t1.sumclaim) as   Estimt_Loss_amt
       ,'1'              as   flag
  from ${owner_1}.tmp_claim_regist_base_info_22 t1
group by registno
union all
 select  t3.registno               as   registno     --报案号
         ,t4.checkercode           as   checkercode  --查勘员工号
         ,t5.username              as   username     --查勘员姓名
         ,t5.mobile                as   mobile       --手机号
         ,t5.comcode               as   comcode      --查勘员归属机构代码
         ,''                       as   Estimt_Loss_amt  --总估损金额
         ,''                       as   flag         --是否立案（1 为立案）
   from  ch_zjc.clmbusi_prplaccidentcaserelated  t3   --事故案件关联信息表
inner join  ch_zjc.clmbusi_prplaccidentcheck t4 --事故查勘信息基本表
     on  t3.accidentno = t4.accidentno
inner join  ch_zjc.clmbusi_prpduser t5
     on  t4.checkercode = t5.usercode
  where  t3.dml_type <> 'D'
    and  t4.dml_type <> 'D'
    and  t5.dml_type <> 'D'
        ) t1
 group by t1.registno ;
"


#取出总估损金额 table_tmp_3   tmp_claim_regist_base_info_02_03
query_7="
select registno, --报案号
       sum(sumclaim) as sumclaim --总估损金额
  from ch_zjc.clmbusi_prplclaimloss
 where dml_type <> 'D'
 group by registno
"

#取出核赔通过、状态有效、计算书发起方式不为14的数据  table_tmp_4   tmp_claim_regist_base_info_02_04
query_8="
select distinct registno, --报案号
       claimno, --立案号
       compensateno, --赔款计算书号
       underwriteflag, --核赔标志 1：核赔通过 2：核赔不通过 3：核赔自动通过
       validstatus, --有效标志(增删改)
       compensatemode, --计算书发起方式 预赔计算书=1，正常计算书（实赔计算书）=2，追偿计算书（代位求偿）=9 ，清付计算书（代位求偿）=10，对内费用计算书=5，分项理算计算书=3，垫付计算书=4，损余回收计算书（特殊）=6，间接理赔费用=7，追偿费用计算书=8，费用计算书=11，对客户费用计算书=12
       isdoautocompensate, --是否做自动理算:0 否、1 是
       sumdutypaid --责任赔款合计
  from ch_zjc.clmbusi_prplcompensate --案件赔款计算书表
 where underwriteflag in ('1', '3') --核赔标志 1：核赔通过 2：核赔不通过 3：核赔自动通过
   and (validstatus not in ('0', '1') or validstatus is null) --有效标志(增删改)
   and (compensatemode not in ('14') or compensatemode is null) --计算书发起方式 预赔计算书=1，正常计算书（实赔计算书）=2，追偿计算书（代位求偿）=9 ，清付计算书（代位求偿）=10，对内费用计算书=5，分项理算计算书=3，垫付计算书=4，损余回收计算书（特殊）=6，间接理赔费用=7，追偿费用计算书=8，费用计算书=11，对客户费用计算书=12
   and dml_type <> 'D'
"

#从task表取出不大于查勘节点任务完成时间数据 table_tmp_9  tmp_claim_regist_base_info_02_09
query_9="
with tmp_claim_regist_base_info_02_05 as (
select registno, --报案号
       tasktype, --任务类型 Check:查勘节点
       endtime --任务完成时间
  from ch_zjc.clmbusi_t_edf_task
 where tasktype = 'Check'
   and dml_type <> 'D'
 group by registno,tasktype,endtime
),
tmp_claim_regist_base_info_02_07 as (
select
  a.registno
, u.usercode
, u.username
, a.comcode as cbcomcode
, u.comcode as ckcomcode
, b.isnewappsubmit as isnewappsubmitcheck
, t.endtime
, q.iscanautocompensate
, q.isdoautocompensate
, s.isdoautocompensate as isauto
, v.taskstatus
, q.isnewappsubmit as isnewappsubmitcompensate
, w.endtime as endtimedoc
, x.endtime as endtimeli
, s.sumdutypaid
, nvl(c.sumclaim, 0) as sumclaim
from ch_zjc.clmbusi_prplregist a
    inner join ch_zjc.clmbusi_prplcheck b on a.registno = b.registno
    left join ${owner_1}.tmp_claim_regist_base_info_02_03 c on a.registno = c.registno
    inner join ch_zjc.clmbusi_t_edf_task t on a.registno = t.registno
    inner join ch_zjc.clmbusi_prpduser u on t.inbox = u.usercode
    left join ${owner_1}.tmp_claim_regist_base_info_02_04 s on s.registno = a.registno
    inner join ch_zjc.clmbusi_prplaccidentcaserelated p on a.registno = p.registno
    left join ch_zjc.clmbusi_prplaccidentcertificate q on p.accidentno = q.accidentno
    inner join ch_zjc.clmbusi_t_edf_task v on v.registno = a.registno
    inner join ch_zjc.clmbusi_t_edf_task w on w.registno = a.registno
    inner join ch_zjc.clmbusi_t_edf_task x on x.registno = a.registno
where t.isphonestraight = '0'
    and t.tasktype = 'Check'
    and v.tasktype = 'Compensate'
    and w.tasktype = 'DocCollect'
    and x.tasktype = 'Compensate'
    and a.involvewound <> '1'
    and a.dml_type <> 'D'
    and b.dml_type <> 'D'
    and t.dml_type <> 'D'
    and u.dml_type <> 'D'
    and p.dml_type <> 'D'
    and q.dml_type <> 'D'
    and v.dml_type <> 'D'
    and w.dml_type <> 'D'
    and x.dml_type <> 'D'
)
select
  a.registno
, a.usercode
, a.username
, a.cbcomcode
, a.ckcomcode
, a.isnewappsubmitcheck
, a.endtime
, a.iscanautocompensate
, a.isdoautocompensate
, a.isauto
, a.taskstatus
, a.isnewappsubmitcompensate
, a.endtimedoc
, a.endtimeli
, a.sumdutypaid
, a.sumclaim
, b.registno
from tmp_claim_regist_base_info_02_07 a
    left join tmp_claim_regist_base_info_02_05 b
    on a.registno = b.registno
        and b.endtime > a.endtime
where b.registno is null
"

#从taskhis表取出不大于查勘节点任务完成时间数据 table_tmp_10  tmp_claim_regist_base_info_02_10
query_10="
with tmp_claim_regist_base_info_02_06 as (
select registno, --报案号
       tasktype, --任务类型 Check:查勘节点
       endtime --任务完成时间
  from ch_zjc.clmbusi_t_edf_taskhis
 where tasktype = 'Check'
   and dml_type <> 'D'
 group by registno,tasktype,endtime
),
tmp_claim_regist_base_info_02_08 as (
select
  a.registno
, u.usercode
, u.username
, a.comcode as cbcomcode
, u.comcode as ckcomcode
, b.isnewappsubmit as isnewappsubmitcheck
, t.endtime
, q.iscanautocompensate
, q.isdoautocompensate
, s.isdoautocompensate as isauto
, v.taskstatus
, q.isnewappsubmit as isnewappsubmitcompensate
, w.endtime as endtimedoc
, x.endtime as endtimeli
, s.sumdutypaid
, nvl(c.sumclaim, 0) as sumclaim
from ch_zjc.clmbusi_prplregist a
    inner join ch_zjc.clmbusi_prplcheck b on a.registno = b.registno
    left join ${owner_1}.tmp_claim_regist_base_info_02_03 c on a.registno = c.registno
    inner join ch_zjc.clmbusi_t_edf_taskhis t on a.registno = t.registno
    inner join ch_zjc.clmbusi_prpduser u on t.inbox = u.usercode
    left join ${owner_1}.tmp_claim_regist_base_info_02_04 s on s.registno = a.registno
    inner join ch_zjc.clmbusi_prplaccidentcaserelated p on a.registno = p.registno
    left join ch_zjc.clmbusi_prplaccidentcertificate q on p.accidentno = q.accidentno
    inner join ch_zjc.clmbusi_t_edf_taskhis v on v.registno = a.registno
    inner join ch_zjc.clmbusi_t_edf_taskhis w on w.registno = a.registno
    inner join ch_zjc.clmbusi_t_edf_taskhis x on x.registno = a.registno
where t.isphonestraight = '0'
    and t.tasktype = 'Check'
    and v.tasktype = 'Compensate'
    and w.tasktype = 'DocCollect'
    and x.tasktype = 'Compensate'
    and a.involvewound <> '1'
    and a.dml_type <> 'D'
    and b.dml_type <> 'D'
    and t.dml_type <> 'D'
    and u.dml_type <> 'D'
    and p.dml_type <> 'D'
    and q.dml_type <> 'D'
    and v.dml_type <> 'D'
    and w.dml_type <> 'D'
    and x.dml_type <> 'D'
)
select a.registno, --报案号
       a.usercode, --查勘员工号
       a.username, --查勘员姓名
       a.cbcomcode, --承保结构
       a.ckcomcode, --查勘机构
       a.isnewappsubmitcheck, --否移动APP提交  1 是  空和0不是
       a.endtime, --查勘任务完成时间
       a.iscanautocompensate, --是否符合自动理算:0否、1是
       a.isdoautocompensate, --是否做自动理算:0否、1是
       a.isauto, --是否做自动理算:0否、1是
       a.taskstatus, --任务状态
       a.isnewappsubmitcompensate, --否移动APP提交  1：是  空和0：不是
       a.endtimedoc, --单证收集任务完成时间
       a.endtimeli, --理算任务完成时间
       a.sumdutypaid, --责任赔款合计
       a.sumclaim, --总估损金额
       b.registno as bregistno --报案号
  from tmp_claim_regist_base_info_02_08 a
  left join tmp_claim_regist_base_info_02_06 b
    on a.registno = b.registno and b.endtime > a.endtime
 where b.registno is null
"

query_10_11="
with tmp_nbs_prplclaim_temp1 as(
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
from ch_zjc.clmbusi_prplclaim a --立案表
left join (select b.registno from ch_zjc.clmbusi_prplclaim b where b.dml_type <> 'D' and (b.endcasedate is null or b.endcasedate = '')) aa
on a.registno = aa.registno
where aa.registno is null
and a.dml_type <> 'D'
),
tmp_nbs_prplclaim_temp2 as(
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
from tmp_nbs_prplclaim_temp1 a --整案结案
inner join  (select b.registno 
from tmp_nbs_prplclaim_temp1 b 
where (b.recaseno is null or b.recaseno = 0)) aa --剔除重开
on a.registno = aa.registno
)

select 
      a.registno as registno
	 ,max(a.endcasedate) as settled_clm_unrecase_dttm
  from tmp_nbs_prplclaim_temp2 a group by registno
"

# 宽表-案件基本信息 字段融合到分区表
# table   ${owner_1}.claim_regist_base_info
query_11="
with tmp_lm_fanqizha_prplclaim as (
select b.* from ch_zjc.clmbusi_prplclaim b  left join
(select distinct (registno) as registno  from ch_zjc.clmbusi_prplclaim
     where casetype not in ('0','1','2','3') or recancelflag is not null or casetype is null) c
   on b.registno = c.registno
   where c.registno is null
)
select
a.registno                                                                as registno
,g.endcasedate                                                            as endcasedate
,''                                                                       as claim_type
,''                                                                       as endcase_cnt
,nvl(cast(g.endcase_money as decimal(22,9)),0)                            as endcase_money
,'0'                                                                      as endcase_status
,substr(b.check_af_rulename, 0, 2000)                                     as check_af_rulename
,b.check_af_num                                                           as check_af_num
,b.check_af_operate_time                                                  as check_af_operate_time
,case when b.check_af_sign = '1'  then '1' else '0' end                   as check_af_sign
,c.checkercode                                                            as checkercode
,c.checkusername                                                          as checkusername
,c.check_comcode                                                          as check_comcode
,c.checkdate                                                              as checkdate
,c.licenseno                                                              as licenseno
,c.damage_time                                                            as damage_time
,d.gen_siu_flag                                                           as gen_siu_flag
,d.gen_siu_time                                                           as gen_siu_time
,e.check_fraud_time                                                       as check_fraud_time
,case when e.check_fraud_flag = '1'  then '1' else '0' end                as check_fraud_flag
,f.rejected_flag                                                          as rejected_flag
,substr(e.check_frand_rulename, 0, 2000)                                  as check_frand_rulename
,nvl(cast(e.check_frand_rl_money as decimal(22,9)),0)                     as check_frand_rl_money
,g.recancelflag                                                           as recancelflag
,nvl(cast(h.scalper_score_810 as decimal(22,9)),0)                        as scalper_score_810
,nvl(cast(i.scalper_score_70 as decimal(22,9)),0)                         as scalper_score_70
,h.scalper_time_810                                                       as scalper_time_810
,i.scalper_time_70                                                        as ascalper_time_70
,''                                                                       as scalper_rulename_70
,''                                                                       as reduce_comp_no
,''                                                                       as reduce_comp_result
,''                                                                       as reduce_comp_audit_time
,''                                                                       as reduce_comp_audit_usercode
,0                                                                        as reduce_comp_money
,j.check_endtime                                                          as check_endtime
,case when j.check_phone_straight = '1'  then '1' else '0' end            as check_phone_straight
,k.check_endtime_survery                                                  as check_endtime_survery
,case when k.check_phone_straight_survery = '1'  then '1'  else '0' end   as check_phone_straight_survery
,l.check_schedule_endtime                                                 as check_schedule_endtime
,case when l.check_schedule_phone_straight = '1'  then '1' else '0' end   as check_schedule_phone_straight
,m.check_schedule_stint_endtime                                           as check_schedule_stint_endtime
,t.comcode                                                                as policy_comcode
,n.check_submit_app                                                       as check_submit_app
,case when o.isdoautocompensate = '1'  then '1'  else '0' end             as isdoautocompensate
,o.allcollecttime                                                         as allcollecttime
,substr(q.certa_af_rulename,0,2000)                                       as certa_af_rulename
,q.certa_af_num                                                           as certa_af_num
,case when q.certa_af_sign = '1'  then '1' else '0' end                   as certa_af_sign
,q.certa_af_operate_time                                                  as certa_af_operate_time
,r.certa_usercode                                                         as certa_usercode
,r.certa_username                                                         as certa_username
,r.certa_comcode                                                          as certa_comcode
,r.certa_date                                                             as certa_date
,s.certa_fraud_time                                                       as certa_fraud_time
,case when s.certa_fraud_flag = '1'  then '1' else '0' end                as certa_fraud_flag
,substr(s.certa_frand_rulename,0,2000)                                    as certa_frand_rulename
,nvl(cast(s.certa_frand_rl_money as decimal(22,9)),0)                     as certa_frand_rl_money
,p.first_compensate_date                                                  as first_compensate_date
,case when o.compensate_submit_app = '1'  then '1' else '0' end           as compensate_submit_app
,t2.mobile                                                                as Chk_Emp_Phone        --'查勘员工电话'       -- 20210201 新增
,t2.flag                                                                  as Claim_Ind            --'是否是注销、拒赔、零结案件(1为是)'  -- 20210201 新增
,t2.Estimt_Loss_amt                                                       as Estimt_Loss_amt      --'总估损金额'
,t3.settled_clm_unrecase_dttm                                             as settled_clm_unrecase_dttm                --'已决案件剔除重开时间'  -- 20210421 新增
,w.isphonestraight                                                        as isphonestraight
,w.compensate_endcasedate                                                 as compensate_endcasedate
,t.canceldate                                                             as canceldate
,v.endtimeli                                                              as endtimeli
,v.iscanautocompensate                                                    as iscanautocompensate
,v.isnewappsubmitcompensate                                               as isnewappsubmitcompensate
,u.sumclaim                                                               as sumclaim
,y.underwriteenddate                                                      as underwriteenddate
,y.underwriteflag                                                         as underwriteflag
,x.auto_underwriteenddate                                                 as auto_underwriteenddate
,x.auto_underwriteflag                                                    as auto_underwriteflag
,'I'                                                                      as etl_stat_cd
,''                                                                       as etl_sys_cd
,'claim_regist_base_info.sh'                                              as etl_job
,'prplfraudriskmain'                                                      as etl_src
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                   as etl_inst_dttm
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                   as etl_upd_dttm
,z.ishighrisk                                                             as ishighrisk
from
(
select registno
from (

  select registno from ch_zjc.clmbusi_prplaccidentcaserelated    where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1) or 'all' = '${ACTION}'
  union all
  select registno from ch_zjc.clmbusi_prplregist       where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1) or 'all' = '${ACTION}'
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplriskrespruleinfo       where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplcaseguidancevrify      where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplfraudriskmain          where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplclaim                  where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplreversegraftinfo       where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplreversegraftruleinfo   where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_t_edf_task                 where to_date(operatetime)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_t_edf_taskhis              where to_date(operatetime)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select registno from ch_zjc.clmbusi_prplcompensate             where to_date(operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION} union all
${UNION} select b.registno
${UNION}    from ch_zjc.clmbusi_prplaccidentcertificate  a
${UNION}    inner join ch_zjc.clmbusi_prplaccidentcaserelated  b
${UNION}            on a.accidentno = b.accidentno
${UNION}    where to_date(a.operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION}  union all
${UNION}  select  b.registno
${UNION}    from ch_zjc.clmbusi_prplaccidentcheck a
${UNION}    inner join ch_zjc.clmbusi_prplaccidentcaserelated b
${UNION}         on b.accidentno = a.accidentno
${UNION}    where to_date(a.operatetimeforhis)  >= date_sub('${currenttime}',1)
${UNION}  union all
${UNION}  select b.registno
${UNION}    from  ch_zjc.clmbusi_prplaccidentcaserelated b
${UNION}    inner join ch_zjc.clmbusi_prplaccidentinfo c
${UNION}        on b.accidentno = c.accidentno
${UNION}    where to_date(c.operatetimeforhis)  >= date_sub('${currenttime}',1)
   ) aa group by registno
)a
left join
         (
         select
              a.registno                                                         as registno
             ,substr(concat_ws('/',collect_set(a.rulename)), 0, 2000)            as check_af_rulename   -- '查勘_反欺诈规则-5使用 \ 进行拼接'
             ,count(1)                                                           as check_af_num
             ,max(a.operatetimeforhis)                                           as check_af_operate_time
             ,case    when count(1) > 0 then '1'
                      else '0'
              end                                                                as check_af_sign
         from ch_zjc.clmbusi_prplriskrespruleinfo a
         where a.nodetype = 'check'
             and a.dml_type != 'D'
         group by a.registno
         ) b
    on a.registno = b.registno
left join
         (
         select
               b.registno                                                                 as registno
              ,a.checkercode                                                              as checkercode
              ,d.username                                                                 as checkusername
              ,d.comcode                                                                  as check_comcode
              ,a.checkdate                                                                as checkdate
              ,b.licenseno                                                                as licenseno
              ,concat(date_format(c.damagestartdate,'yyyy-MM-dd'),' ',c.damagestarthour)  as damage_time
          from ch_zjc.clmbusi_prplaccidentcheck a
          inner join ch_zjc.clmbusi_prplaccidentcaserelated b
              on a.accidentno = b.accidentno
          inner join ch_zjc.clmbusi_prplaccidentinfo c
              on b.accidentno = c.accidentno
          inner join ch_zjc.clmbusi_prpduser d
              on a.checkercode = d.usercode
          where a.dml_type != 'D'
              and b.dml_type != 'D'
              and c.dml_type != 'D'
              and d.dml_type != 'D'
         )c
    on a.registno = c.registno
left join
         (
         select
               a.registno                               as registno
              ,'1'                                      as gen_siu_flag
              ,a.operatetimeforhis                      as gen_siu_time
          from ch_zjc.clmbusi_prplcaseguidancevrify a
          where a.dml_type != 'D'
              and a.issubmitsurvey in ('1', '2')
              and a.dutytrackhandlcode is not null
         )d
    on a.registno = d.registno
left join
         (
          select
               a.registno                               as registno
              ,max(a.operatetimeforhis)                 as check_fraud_time
              ,'1'                                      as check_fraud_flag
              ,substr(concat_ws('/',collect_set(b.rulename)), 0, 2000)         as check_frand_rulename -- '欺诈规则描述'
              ,max(a.fraudrecovermoney)                 as check_frand_rl_money

          from (select
                   registno --报案号
                  ,caseflag
                  ,operatetimeforhis
                  ,fraudrecovermoney     --欺诈挽回金额
                  ,row_number() over(partition by registno order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
             where dml_type<>'D') a          --理赔反欺诈风险标识主表
          inner join ch_zjc.clmbusi_prplriskrespruleinfo b --反欺诈风险结果规则信息表
              on b.registno = a.registno
          where caseflag in ('1', '2')    --1欺诈,2疑似欺诈
              and b.nodetype = 'check' --查勘
              and b.dml_type <> 'D'
              and a.rn = 1
          group by a.registno
         )e
    on a.registno = e.registno
left join
         (
          select
               a.registno                               as registno
              ,'1'                                      as rejected_flag
          from (select t.registno,t.endcasedate,t.recancelflag,t.casetype,
                  row_number() over(partition by t.registno order by t.endcasedate desc) rn
                  from tmp_lm_fanqizha_prplclaim t
                  where t.dml_type<>'D') a
          where a.recancelflag is null --剔除重开案件
             and a.rn = 1
             and a.CASETYPE in ('0', '1', '3') --注销拒赔类型：0注销、1拒赔、2正常、3零结案、4注销申请、5拒赔申请、6零结案申请
         )f
    on a.registno = f.registno
left join
         (
          select
               a.registno                               as registno
              ,a.endcasedate                            as endcasedate
              ,sum(b.sumclaim)                          as endcase_money
              ,case when a.recancelflag is null
                  or a.recancelflag='' then '0'
                  else '1' end                          as recancelflag
          from (
              select t.registno,t.claimno,t.endcasedate,t.recancelflag,t.casetype,
                  row_number() over(partition by t.registno order by t.endcasedate desc) rn
                  from  tmp_lm_fanqizha_prplclaim t
                  WHERE T.dml_type<>'D') a
            inner join tmp_lm_fanqizha_prplclaim b
               on a.registno = b.registno
          where a.rn = 1
          and b.dml_type <> 'D'
          group by a.registno,a.endcasedate,
          case when a.recancelflag is null or a.recancelflag='' then '0' else '1' end
         )g
    on a.registno = g.registno
left join
         (
          select
               a.registno                               as registno
              ,a.scalperscore                           as scalper_score_810
              ,a.operatetimeforhis                      as scalper_time_810

          from
          (
              select
                   registno
                  ,nvl(score,'0') as scalperscore
                  ,operatetimeforhis
                  ,row_number() over(partition by registno order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplreversegraftinfo
              where dml_type != 'D'
                  and score >= 810
          )a
          where a.rn = 1
         )h
    on a.registno = h.registno
left join
         (
          select
               a.registno                               as registno
              ,a.sumgraftrulescore                      as scalper_score_70
              ,a.operatetimeforhis                      as scalper_time_70
          from
          (
              select
                   registno
                  ,nvl(sumgraftrulescore,'0') as sumgraftrulescore
                  ,operatetimeforhis
                  ,row_number() over(partition by registno order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplreversegraftruleinfo
              where dml_type != 'D'
                  and sumgraftrulescore >= 70
          )a
          where a.rn = 1
         )i
    on a.registno = i.registno
left join
         (
          select
               a.registno                               as registno                         -- '案件号'
              ,a.check_endtime                          as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
              ,a.check_phone_straight                   as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
          from ${table_tmp_4} a
         )j
    on a.registno = j.registno
left join
         (
          select
               a.registno                               as registno                         -- '案件号'
              ,a.check_endtime                          as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
              ,a.check_phone_straight                   as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
          from ${table_tmp_9}    a
         )k
    on a.registno = k.registno
left join
         (
          select
               a.registno                               as registno                         -- '案件号'
              ,a.check_schedule_endtime                 as check_schedule_endtime           -- '查勘_调度_任务结束时间'
              ,a.check_schedule_phone_straight          as check_schedule_phone_straight    -- '查勘_调度_是否电话直赔 0否 1是 '
          from ${table_tmp_5}  a
         )l
    on a.registno = l.registno
left join
         (
          select
               a.registno                               as registno                         -- '案件号'
              ,a.check_schedule_stint_endtime           as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
          from ${table_tmp_8}   a
         )m
    on a.registno = m.registno
left join
         (
          select
               a.registno                               as registno
              ,nvl(a.isnewappsubmit,'0')                as check_submit_app
          from ch_zjc.clmbusi_prplcheck  a
          where a.dml_type != 'D'
         )n
    on a.registno = n.registno
left join
         (
          select
               b.registno                               as registno
              ,max(nvl(a.isdoautocompensate,'0'))       as isdoautocompensate
              ,max(a.allcollecttime)                    as allcollecttime
              ,max(nvl(a.isnewappsubmit,'0'))           as compensate_submit_app
          from ch_zjc.clmbusi_prplaccidentcertificate  a
          inner join ch_zjc.clmbusi_prplaccidentcaserelated  b
              on a.accidentno = b.accidentno
          where a.dml_type != 'D'
              and b.dml_type != 'D'
          group by b.registno
         )o
    on a.registno = o.registno
left join
         (
          select
               a.registno                               as registno
              ,a.inserttimeforhis                       as first_compensate_date
          from
          (
              select
                   registno
                  ,inserttimeforhis
                  ,row_number() over(partition by registno order by inserttimeforhis desc) nn
              from ch_zjc.clmbusi_prplcompensate
              where dml_type != 'D'
             and underwriteflag in ('1','3')
             and compensatemode not in ('7','14')
             and validstatus is null
          )a
          where a.nn = 1
         )p
    on a.registno = p.registno
left join
         (
          select
               a.registno
              , substr(concat_ws('/',collect_set(a.rulename)), 0, 2000) as certa_af_rulename  --触发件数】清单：
              , count(1)                                                as certa_af_num
              , case when count(1)>0 then '1'  else '0'
                end                                                     as certa_af_sign
              , max(a.operatetimeforhis)                                as certa_af_operate_time
          from ch_zjc.clmbusi_prplriskrespruleinfo a
          where a.nodetype = 'certa'
          and a.dml_type != 'D'
          group by a.registno
         )q
    on a.registno = q.registno
left join
         (
          select
               b.registno as registno
              ,a.checkercode as certa_usercode
              ,d.username as certa_username
              ,d.comcode as certa_comcode
              ,a.checkdate as certa_date
          from ch_zjc.clmbusi_prplaccidentcheck a
          inner join ch_zjc.clmbusi_prplaccidentcaserelated b
               on b.accidentno = a.accidentno
          inner join ch_zjc.clmbusi_prplaccidentinfo c
               on b.accidentno = c.accidentno
          inner join ch_zjc.clmbusi_prpduser d
               on a.checkercode = d.usercode
          where a.dml_type != 'D'
              and b.dml_type != 'D'
              and c.dml_type != 'D'
              and d.dml_type != 'D'
         )r
    on a.registno = r.registno
left join
         (
          select
               a.registno                 as registno
              , max(a.operatetimeforhis)  as certa_fraud_time
              , '1'                       as certa_fraud_flag
              , substr(concat_ws('/',collect_set(b.rulename)), 0, 2000) as certa_frand_rulename
              , max(a.fraudrecovermoney)  as certa_frand_rl_money
          from (select
                   registno --报案号
                  ,caseflag
                  ,operatetimeforhis
                  ,fraudrecovermoney     --欺诈挽回金额
                  ,row_number() over(partition by registno order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
             where dml_type<>'D') a          --理赔反欺诈风险标识主表
          inner join ch_zjc.clmbusi_prplriskrespruleinfo b --反欺诈风险结果规则信息表
              on b.registno = a.registno
          where caseflag in ('1', '2')    --1欺诈,2疑似欺诈
              and b.nodetype = 'certa' --查勘
              and b.dml_type <> 'D'
              and a.rn = 1
          group by a.registno
         )s
    on a.registno = s.registno
left join ch_zjc.clmbusi_prplregist t
   on a.registno = t.registno
left join ${table_tmp_12} t2
  on a.registno = t2.registno
left join ${table_tmp_13} t3
  on a.registno = t3.registno
left join
       (select registno, --报案号
              sum(sumclaim) as sumclaim --总估损金额
       from ch_zjc.clmbusi_prplclaimloss
       where dml_type <> 'D'
       group by registno
       )u
   on a.registno = u.registno
left join
       (
        select aa.registno,
               aa.usercode,
               aa.username,
               aa.cbcomcode,
               aa.ckcomcode,
               aa.iscanautocompensate,
               aa.isnewappsubmitcompensate,
               min(aa.endtimeli) as endtimeli,
               aa.sumclaim
          from (select aa.registno,
                       aa.usercode,
                       aa.username,
                       aa.cbcomcode,
                       aa.ckcomcode,
                       aa.iscanautocompensate,
                       aa.isnewappsubmitcompensate,
                       aa.endtimeli,
                       aa.sumclaim
                  from ${owner_1}.tmp_claim_regist_base_info_02_09 aa
                union all
                select aa.registno,
                       aa.usercode,
                       aa.username,
                       aa.cbcomcode,
                       aa.ckcomcode,
                       aa.iscanautocompensate,
                       aa.isnewappsubmitcompensate,
                       aa.endtimeli,
                       aa.sumclaim
                  from ${owner_1}.tmp_claim_regist_base_info_02_10 aa) aa
         group by aa.registno,
                  aa.usercode,
                  aa.username,
                  aa.cbcomcode,
                  aa.ckcomcode,
                  aa.iscanautocompensate,
                  aa.isnewappsubmitcompensate,
                  aa.sumclaim
       )v
   on a.registno = v.registno
 left join
       (
         select registno,max(isphonestraight) as isphonestraight,max(compensate_endcasedate) as compensate_endcasedate from(
         select
         prplclaim.registno                                  as registno --报案号
         ,t_edf_task_taskhis.isphonestraight                 as isphonestraight
         ,prplclaim.endcasedate                              as compensate_endcasedate
         from tmp_lm_fanqizha_prplclaim prplclaim
         inner join ch_zjc.clmbusi_prplregist prplregist --案件基本信息表
         on prplclaim.registno = prplregist.registno
         inner join (select aa.registno --报案号
                           ,aa.isphonestraight --是否电话直赔 0否 1是
         from (
         select registno --报案号
                ,isphonestraight --是否电话直赔 0否 1是
                ,row_number() over(partition by registno order by endtime desc) rn --排序字段
                   from ch_zjc.clmbusi_t_edf_task --工作流任务表
                  where lower(taskcatalog) in ('compensate') --理算
                  and isphonestraight = '1' --是否电话直赔 0否 1是
                  and businessstatus = '2'
                 and dml_type<>'D') aa where aa.rn = 1
         union
         select aa.registno --报案号
               ,aa.isphonestraight --是否电话直赔 0否 1是
         from (
         select registno --报案号
                ,isphonestraight --是否电话直赔 0否 1是
                ,row_number() over(partition by registno order by endtime desc) rn --排序字段
                   from ch_zjc.clmbusi_t_edf_taskhis --工作流任务历史表
                  where lower(taskcatalog) in ('compensate') --理算
                  and isphonestraight = '1' --是否电话直赔 0否 1是
                  and businessstatus = '2'
                 and dml_type<>'D') aa where aa.rn = 1) t_edf_task_taskhis --（20210330修改新增）
             on prplregist.registno = t_edf_task_taskhis.registno
         where prplregist.dml_type<>'D'

         union all

         select
         prplregist.registno                                 as registno --报案号
         ,prplaccidentinfo.isphonestraight                   as isphonestraight
         ,''                                                 as compensate_endcasedate
         from ch_zjc.clmbusi_prplregist prplregist --案件基本信息表
         inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated --事故案件关联信息表
         on prplregist.registno = prplaccidentcaserelated.registno
         inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
         on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
         where prplregist.dml_type<>'D'
         and prplaccidentcaserelated.dml_type<>'D'
         and prplaccidentinfo.dml_type<>'D'
         ) aa
         group by registno
       )w
   on a.registno = w.registno
left join
         (
          select clmbusi_prplcompensate.registno               as registno--报案号
                ,clmbusi_prplcompensate.underwriteenddate      as auto_underwriteenddate--核赔完成日期
                ,'1'                                           as auto_underwriteflag
            from (select registno, --报案号
                  underwriteenddate, --理算完成时间
                  underwriteflag,
                  compensateno,
                  validstatus,
                  row_number() over(partition by registno order by underwriteenddate desc) nn
             from ch_zjc.clmbusi_prplcompensate
             where dml_type<>'D'
             and underwriteflag = '3' ----核赔标志 1核赔通过 2核赔不通过 3核赔自动通过
             and validstatus is null --有效理算书
             and compensatemode not in ('7', '14') --剔除计算书发起方式为批赔和待查勘费数据
             ) clmbusi_prplcompensate --案件赔款计算书表
           inner join ch_zjc.clmbusi_prplregist --案件基本信息表
              on clmbusi_prplcompensate.registno = clmbusi_prplregist.registno
           where clmbusi_prplcompensate.nn = 1
             and clmbusi_prplregist.dml_type<>'D'
         )x
    on a.registno = x.registno
left join
         (
          select clmbusi_prplcompensate.registno              as registno--报案号
                ,clmbusi_prplcompensate.underwriteenddate     as underwriteenddate
                ,'1'                                          as underwriteflag
            from (select registno, --报案号
                  underwriteenddate, --理算完成时间
                  underwriteflag,
                  compensateno,
                  validstatus,
                  row_number() over(partition by registno order by underwriteenddate desc) nn
             from ch_zjc.clmbusi_prplcompensate
             where dml_type<>'D'
             and underwriteflag in ('1','3') ----核赔标志 1核赔通过 2核赔不通过 3核赔自动通过
             and validstatus is null --有效理算书
             and compensatemode not in ('7', '14') --剔除计算书发起方式为批赔和待查勘费数据
             ) clmbusi_prplcompensate --案件赔款计算书表
           inner join ch_zjc.clmbusi_prplregist --案件基本信息表
              on clmbusi_prplcompensate.registno = clmbusi_prplregist.registno
           where clmbusi_prplcompensate.nn = 1
             and clmbusi_prplregist.dml_type<>'D'
         )y
    on a.registno = y.registno
left join
         (
          select
               a.registno                               as registno
              ,a.ishighrisk                             as ishighrisk
          from
          (
              select
                   registno
                  ,ishighrisk
                  ,row_number() over(partition by registno order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplreversegraftruleinfo
              where dml_type != 'D'
                  and ishighrisk = '1'
          )a
          where a.rn = 1
         )z
    on a.registno = z.registno
"

query_11_12="
select
         registno
        ,endcasedate
        ,claim_type
        ,endcase_cnt
        ,endcase_money
        ,endcase_status
        ,check_af_rulename
        ,check_af_num
        ,check_af_operate_time
        ,check_af_sign
        ,checkercode
        ,checkusername
        ,check_comcode
        ,checkdate
        ,licenseno
        ,damage_time
        ,gen_siu_flag
        ,gen_siu_time
        ,check_fraud_time
        ,check_fraud_flag
        ,rejected_flag
        ,check_frand_rulename
        ,check_frand_rl_money
        ,recancelflag
        ,scalper_score_810
        ,scalper_score_70
        ,scalper_time_810
        ,scalper_time_70
        ,scalper_rulename_70
        ,reduce_comp_no
        ,reduce_comp_result
        ,reduce_comp_audit_time
        ,reduce_comp_audit_usercode
        ,reduce_comp_money
        ,check_endtime
        ,check_phone_straight
        ,check_endtime_survery
        ,check_phone_straight_survery
        ,check_schedule_endtime
        ,check_schedule_phone_straight
        ,check_schedule_stint_endtime
        ,policy_comcode
        ,check_submit_app
        ,isdoautocompensate
        ,allcollecttime
        ,certa_af_rulename
        ,certa_af_num
        ,certa_af_sign
        ,certa_af_operate_time
        ,certa_usercode
        ,certa_username
        ,certa_comcode
        ,certa_date
        ,certa_fraud_time
        ,certa_fraud_flag
        ,certa_frand_rulename
        ,certa_frand_rl_money
        ,first_compensate_date
        ,compensate_submit_app
        ,Chk_Emp_Phone
        ,Claim_Ind
        ,Estimt_Loss_amt
        ,settled_clm_unrecase_dttm
        ,isphonestraight
        ,compensate_endcasedate
        ,canceldate
        ,endtimeli
        ,iscanautocompensate
        ,isnewappsubmitcompensate
        ,sumclaim
        ,underwriteenddate
        ,underwriteflag
        ,auto_underwriteenddate
        ,auto_underwriteflag
        ,etl_stat_cd
        ,etl_sys_cd
        ,etl_job
        ,etl_src
        ,etl_inst_dttm
        ,etl_upd_dttm
        ,ishighrisk
  from ${table_all}
 where part_zone = '${part_zone_yesterday}' 
"

query_12="
select
         registno
        ,endcasedate
        ,claim_type
        ,endcase_cnt
        ,endcase_money
        ,endcase_status
        ,check_af_rulename
        ,check_af_num
        ,check_af_operate_time
        ,check_af_sign
        ,checkercode
        ,checkusername
        ,check_comcode
        ,checkdate
        ,licenseno
        ,damage_time
        ,gen_siu_flag
        ,gen_siu_time
        ,check_fraud_time
        ,check_fraud_flag
        ,rejected_flag
        ,check_frand_rulename
        ,check_frand_rl_money
        ,recancelflag
        ,scalper_score_810
        ,scalper_score_70
        ,scalper_time_810
        ,scalper_time_70
        ,scalper_rulename_70
        ,reduce_comp_no
        ,reduce_comp_result
        ,reduce_comp_audit_time
        ,reduce_comp_audit_usercode
        ,reduce_comp_money
        ,check_endtime
        ,check_phone_straight
        ,check_endtime_survery
        ,check_phone_straight_survery
        ,check_schedule_endtime
        ,check_schedule_phone_straight
        ,check_schedule_stint_endtime
        ,policy_comcode
        ,check_submit_app
        ,isdoautocompensate
        ,allcollecttime
        ,certa_af_rulename
        ,certa_af_num
        ,certa_af_sign
        ,certa_af_operate_time
        ,certa_usercode
        ,certa_username
        ,certa_comcode
        ,certa_date
        ,certa_fraud_time
        ,certa_fraud_flag
        ,certa_frand_rulename
        ,certa_frand_rl_money
        ,first_compensate_date
        ,compensate_submit_app
        ,Chk_Emp_Phone
        ,Claim_Ind
        ,Estimt_Loss_amt
        ,settled_clm_unrecase_dttm
        ,isphonestraight
        ,compensate_endcasedate
        ,canceldate
        ,endtimeli
        ,iscanautocompensate
        ,isnewappsubmitcompensate
        ,sumclaim
        ,underwriteenddate
        ,underwriteflag
        ,auto_underwriteenddate
        ,auto_underwriteflag
        ,etl_stat_cd
        ,etl_sys_cd
        ,etl_job
        ,etl_src
        ,etl_inst_dttm
        ,etl_upd_dttm
        ,ishighrisk
  from ${table_inc}
"

query_13="
alter table ${owner_1}.tmp_claim_regist_base_info_all drop if exists partition(part_zone='$twodaysago'); 
alter table ${owner_1}.tmp_claim_regist_base_info_all add if not exists partition(part_zone='$part_zone');
insert overwrite table ${owner_1}.tmp_claim_regist_base_info_all partition(part_zone='$part_zone')
select
         registno
        ,endcasedate
        ,claim_type
        ,endcase_cnt
        ,endcase_money
        ,endcase_status
        ,check_af_rulename
        ,check_af_num
        ,check_af_operate_time
        ,check_af_sign
        ,checkercode
        ,checkusername
        ,check_comcode
        ,checkdate
        ,licenseno
        ,damage_time
        ,gen_siu_flag
        ,gen_siu_time
        ,check_fraud_time
        ,check_fraud_flag
        ,rejected_flag
        ,check_frand_rulename
        ,check_frand_rl_money
        ,recancelflag
        ,scalper_score_810
        ,scalper_score_70
        ,scalper_time_810
        ,scalper_time_70
        ,scalper_rulename_70
        ,reduce_comp_no
        ,reduce_comp_result
        ,reduce_comp_audit_time
        ,reduce_comp_audit_usercode
        ,reduce_comp_money
        ,check_endtime
        ,check_phone_straight
        ,check_endtime_survery
        ,check_phone_straight_survery
        ,check_schedule_endtime
        ,check_schedule_phone_straight
        ,check_schedule_stint_endtime
        ,policy_comcode
        ,check_submit_app
        ,isdoautocompensate
        ,allcollecttime
        ,certa_af_rulename
        ,certa_af_num
        ,certa_af_sign
        ,certa_af_operate_time
        ,certa_usercode
        ,certa_username
        ,certa_comcode
        ,certa_date
        ,certa_fraud_time
        ,certa_fraud_flag
        ,certa_frand_rulename
        ,certa_frand_rl_money
        ,first_compensate_date
        ,compensate_submit_app
        ,Chk_Emp_Phone
        ,Claim_Ind
        ,Estimt_Loss_amt
        ,settled_clm_unrecase_dttm
        ,isphonestraight
        ,compensate_endcasedate
        ,canceldate
        ,endtimeli
        ,iscanautocompensate
        ,isnewappsubmitcompensate
        ,sumclaim
        ,underwriteenddate
        ,underwriteflag
        ,auto_underwriteenddate
        ,auto_underwriteflag
        ,etl_stat_cd
        ,etl_sys_cd
        ,etl_job
        ,etl_src
        ,etl_inst_dttm
        ,etl_upd_dttm
        ,ishighrisk
  from ${table}
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-插入字段-案件号 查勘结束时间 线上案件成功率 到临时中间表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-插入字段-案件号 查勘结束时间 移动APP查勘使用率 到临时中间表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_9}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-插入字段-案件号 查勘调度时间 到临时中间表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_5}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-插入字段-案件号 查勘调度时间 到临时中间表"   ${logfile}
Insert_Overwrite "${query_4}" "${table_tmp_8}" "${logfile}" "${source_para}"

# 2021-02-01 base_info 新增风险审核一般调查数据 到临时表
Shlog "INFO" "query_5-插入风险审核一般调查数据 到临时表"   ${logfile}
Insert_Overwrite "${query_5}" "${table_tmp_11}" "${logfile}" "${source_para}"

# 2021-02-01 base_info 新增风险审核基础数据 到临时表
Shlog "INFO" "query_6-插入风险审核基础数据 到临时表"   ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${table_tmp_12}" "${source_para}"

Shlog "INFO" "query_7-取出总估损金额 到临时中间表"   ${logfile}
Insert_Overwrite "${query_7}" "${table_tmp_02_03}" "${logfile}" "${source_para}"

Shlog "INFO" "query_8-取出核赔通过、状态有效、计算书发起方式不为14的数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_8}" "${table_tmp_02_04}" "${logfile}" "${source_para}"

Shlog "INFO" "query_9-从task表取出不大于查勘节点任务完成时间数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_9}" "${table_tmp_02_09}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10-从taskhis表取出不大于查勘节点任务完成时间数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_10}" "${table_tmp_02_10}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10_11-插入字段-案件号 查勘调度时间 到临时中间表 到临时中间表"   ${logfile}
Insert_Overwrite "${query_10_11}" "${table_tmp_13}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11-宽表-增量案件基本信息 字段融合到分区表"   ${logfile}
Insert_Overwrite "${query_11}" "${table_inc}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11_12-宽表-增量案件基本信息 字段融合到分区表"   ${logfile}
Insert_Overwrite "${query_11_12}" "${table}" "${logfile}" "${source_para}"

Shlog "INFO" "query_12-宽表-全量案件基本信息"   ${logfile}
Merge_BySql "${table}" "${query_12} " "registno" "${logfile}"  "${source_para}" 

Shlog "INFO" "query_13-宽表-增量案件基本信息 字段融合到分区表"   ${logfile}
Insert_Partition "${query_13}" "${logfile}" "${table_all}" "${source_para}" 

Shlog "INFO" "CLAIM_REGIST_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-案件基本信息-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


