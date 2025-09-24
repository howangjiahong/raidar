#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_LOSS_APPROVAL.sh
#脚本功能:      宽表-定损单信息(车)-宽表生成逻辑
#编写人  :      hebinfeng
#编写日期:      2020-09-19
#修改记录:
# sh CLAIM_CAR_LOSS_APPROVAL.sh -s 2020-09-17 -e 2020-09-17 -d 2020-04-01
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
part_zone_yesterday=${v_beg_date//-/}
currenttime=${v_end_date}

owner_1="ch_zzt_zhlp_dev"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_car_loss_approval_1"
table_tmp_2="${owner_1}.tmp_claim_car_loss_approval_2"
tmp_table_3="${owner_1}.tmp_claim_person_car_loss_approval_03"
tmp_table_4="${owner_1}.tmp_claim_person_car_loss_approval_04"
tmp_table_5="${owner_1}.tmp_claim_person_car_loss_approval_05"
tmp_table_6="${owner_1}.tmp_claim_person_car_loss_approval_06"
tmp_table_7="${owner_1}.tmp_claim_person_car_loss_approval_07"
table_tmp_main="${owner_1}.tmp_claim_car_loss_approval_main"

table_inc="${owner_1}.tmp_claim_car_loss_approval_inc"
table="${owner_1}.claim_car_loss_approval"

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
#1.取出首次提交配件数据
#2.取出首次提交工时数据
#3.取出首次提交辅料数据    tmp_claim_person_car_loss_approval_03
query_2="
select k.lossapprovalid,
       k.trackid,
       count(1) as first_sub_num, --首次提交配件数量
       sum(k.sumdefloss) as first_sub_amount, --首次提交配件金额
       'first_pjjine'
  from ch_zjc.clmbusi_prplcarcomponenttrack k
 where k.functype = 'CarLossApproval'
   and k.dml_type <> 'D'
   and k.operatestatus <> 'D'
 group by k.lossapprovalid, k.trackid

 union all

 select k.lossapprovalid,
       k.trackid,
       count(1) as first_sub_num, --首次提交工时数量
       sum(k.sumcetainloss) as first_sub_amount, --首次提交工时金额
       'first_gsjine'
  from ch_zjc.clmbusi_prplcarrepairfeetrack k
 where k.functype = 'CarLossApproval'
   and k.dml_type <> 'D'
   and k.operatestatus <> 'D'
 group by k.lossapprovalid, k.trackid

union all

select k.lossapprovalid,
       k.trackid,
       count(1) as first_sub_num, --首次提交辅料数量
       sum(k.materialfee) as first_sub_amount, --首次提交辅料金额
       'first_fljine'
  from ch_zjc.clmbusi_prplcarmaterialtrack k
 where k.functype = 'CarLossApproval'
   and k.dml_type <> 'D'
   and k.operatestatus <> 'D'
 group by k.lossapprovalid, k.trackid
"

#4.取出task首次提交相关数据 tmp_claim_person_car_loss_approval_04
query_3="
select
      a.registno, --报案号
      c.lossapprovalid, --定损单号
      c.lossapprovalcode, --定损员工号
      c.lossapprovalname, --定损员姓名
      c.itemid, --损失标的
      c.lossapprovalenddate, --定损完成时间
      e.comcode as comcoded, --定损员归属机构
      a.comcode as comcodec, --承保机构
      t.endtime, --定损提交时间
      t.createtime, --任务创建时间
      c.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
      nvl(c.firstlossapproval, 0) as firstlossapproval_amount, --初次定损金额（首次提交金额）
      nvl(tt3.first_sub_num, 0) as first_flshuliang, --首次提交辅料数量
      nvl(tt3.first_sub_amount, 0) as first_fljine, --首次提交辅料金额
      nvl(tt2.first_sub_num, 0) as first_gsshuliang, --首次提交工时数量
      nvl(tt2.first_sub_amount, 0) as first_gsjine, --首次提交工时金额
      nvl(tt1.first_sub_num, 0) as first_pjshuliang, --首次提交配件数量
      nvl(tt1.first_sub_amount, 0) as first_pjjine, --首次提交配件金额
      c.inserttimeforhis, --首次提交时间
      case when d.itemtype = 'W' then 1
      when d.itemtype = 'P' then 2
      when d.itemtype = 'C' then 3 else 0 end as itemtype --标的类型 1:人、2:财、3:车
from ch_zjc.clmbusi_prplregist a --案件基本信息表
  inner join ch_zjc.clmbusi_prplclaimlossitems d --案件与损失标的关联关系表
     on a.registno = d.registno
  inner join ch_zjc.clmbusi_prplcarlossapprovaltrack c --理赔涉案车辆标的定核损任务主表轨迹表
     on d.itemid = c.itemid
  inner join ch_zjc.clmbusi_t_edf_task t --工作流任务表
     on c.lossapprovalid = t.businesskey and a.registno = t.registno
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_pjjine') tt1 --首次提交配件
    on c.lossapprovalid = tt1.lossapprovalid and tt1.trackid = t.trackid
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_gsjine') tt2 --首次提交工时
    on c.lossapprovalid = tt2.lossapprovalid and tt2.trackid = t.trackid
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_fljine') tt3 --首次提交辅料
    on c.lossapprovalid = tt3.lossapprovalid and tt3.trackid = t.trackid
  inner join ch_zjc.clmbusi_prpduser e --员工代码表
    on e.usercode = c.lossapprovalcode
  where d.validstatus = '1' --有效状态
    and t.tasktype = 'CarLossApproval' --车辆定损
    and t.taskstatus='9' --已完成
    and a.isonlinecase = '0' --是否在线案件 1-是 0-否
    and c.lossapprovaltimes = 1 --定损次数
    and a.dml_type<>'D'
    and d.dml_type<>'D'
    and c.dml_type<>'D'
    and t.dml_type<>'D'
    and e.dml_type<>'D'
"
#5.取出taskhis首次提交相关数据 tmp_claim_person_car_loss_approval_05
query_4="
select
      a.registno, --报案号
      c.lossapprovalid, --定损单号
      c.lossapprovalcode, --定损员工号
      c.lossapprovalname, --定损员姓名
      c.itemid, --损失标的
      c.lossapprovalenddate, --定损完成时间
      e.comcode as comcoded, --定损员归属机构
      a.comcode as comcodec, --承保机构
      t.endtime, --定损提交时间
      t.createtime, --任务创建时间
      c.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
      nvl(c.firstlossapproval, 0) as firstlossapproval_amount, --初次定损金额（首次提交金额）
      nvl(tt3.first_sub_num, 0) as first_flshuliang, --首次提交辅料数量
      nvl(tt3.first_sub_amount, 0) as first_fljine, --首次提交辅料金额
      nvl(tt2.first_sub_num, 0) as first_gsshuliang, --首次提交工时数量
      nvl(tt2.first_sub_amount, 0) as first_gsjine, --首次提交工时金额
      nvl(tt1.first_sub_num, 0) as first_pjshuliang, --首次提交配件数量
      nvl(tt1.first_sub_amount, 0) as first_pjjine, --首次提交配件金额
      c.inserttimeforhis, --首次提交时间
      case when d.itemtype = 'W' then 1
      when d.itemtype = 'P' then 2
      when d.itemtype = 'C' then 3 else 0 end as itemtype --标的类型 1:人、2:财、3:车
from ch_zjc.clmbusi_prplregist a --案件基本信息表
  inner join ch_zjc.clmbusi_prplclaimlossitems d --案件与损失标的关联关系表
    on a.registno = d.registno
  inner join ch_zjc.clmbusi_prplcarlossapprovaltrack c --理赔涉案车辆标的定核损任务主表轨迹表
    on d.itemid = c.itemid
  inner join ch_zjc.clmbusi_t_edf_taskhis t --工作流任务表
    on c.lossapprovalid = t.businesskey and a.registno = t.registno
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_pjjine') tt1 --首次提交配件
    on c.lossapprovalid = tt1.lossapprovalid and tt1.trackid = t.trackid
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_gsjine') tt2 --首次提交工时
    on c.lossapprovalid = tt2.lossapprovalid and tt2.trackid = t.trackid
  left join
  (select lossapprovalid,trackid,first_sub_num,first_sub_amount,flag_code
      from ${owner_1}.tmp_claim_person_car_loss_approval_03
      where flag_code = 'first_fljine') tt3 --首次提交辅料
    on c.lossapprovalid = tt3.lossapprovalid and tt3.trackid = t.trackid
  inner join ch_zjc.clmbusi_prpduser e --员工代码表
    on e.usercode = c.lossapprovalcode
  where d.validstatus = '1' --有效状态
    and t.tasktype = 'CarLossApproval' --车辆定损
    and t.taskstatus='9' --已完成
    and a.isonlinecase = '0' --是否在线案件 1-是 0-否
    and c.lossapprovaltimes = 1 --定损次数
    and a.dml_type<>'D'
    and d.dml_type<>'D'
    and c.dml_type<>'D'
    and t.dml_type<>'D'
    and e.dml_type<>'D'
"

#6.取出符合task条件数据 tmp_claim_person_car_loss_approval_06
query_5="
select
      a.registno, --报案号
      a.lossapprovalid, --定损单号
      a.lossapprovalcode, --定损员工号
      a.lossapprovalname, --定损员姓名
      a.itemid, --损失标的
      a.lossapprovalenddate, --定损完成时间
      a.comcoded, --定损员归属机构
      a.comcodec, --承保机构
      a.endtime, --定损提交时间
      a.createtime, --任务创建时间
      a.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
      a.firstlossapproval_amount, --初次定损金额（首次提交金额）
      a.first_flshuliang, --首次提交辅料数量
      a.first_fljine, --首次提交辅料金额
      a.first_gsshuliang, --首次提交工时数量
      a.first_gsjine, --首次提交工时金额
      a.first_pjshuliang, --首次提交配件数量
      a.first_pjjine, --首次提交配件金额
      a.inserttimeforhis, --首次提交时间
      a.itemtype, --标的类型 C:车、P:财、W:人
      b.itemid as bitemid, --损失标的, --损失标的,
      b.lossapprovalid as blossapprovalid, --定损单号
      c.registno as cregistno, --报案号
      c.businesskey as cbusinesskey --代理业务标识号
from ${owner_1}.tmp_claim_person_car_loss_approval_04 a
  left join ch_zjc.clmbusi_prplcarlossapprovaltrack b
    on a.itemid = b.itemid and a.lossapprovalid = b.lossapprovalid and b.inserttimeforhis < a.inserttimeforhis
  left join ch_zjc.clmbusi_t_edf_task c
    on a.registno = c.registno and a.lossapprovalid = c.businesskey and c.tasktype = 'CarLossApproval' and c.createtime < a.createtime
  where (b.itemid is null or b.lossapprovalid is null) and (c.registno is null or c.businesskey is null)
"

#7.取出符合条件数据 tmp_claim_person_car_loss_approval_07
query_6="
select
      a.registno, --报案号
      a.lossapprovalid, --定损单号
      a.lossapprovalcode, --定损员工号
      a.lossapprovalname, --定损员姓名
      a.itemid, --损失标的
      a.lossapprovalenddate, --定损完成时间
      a.comcoded, --定损员归属机构
      a.comcodec, --承保机构
      a.endtime, --定损提交时间
      a.createtime, --任务创建时间
      a.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
      a.firstlossapproval_amount, --初次定损金额（首次提交金额）
      a.first_flshuliang, --首次提交辅料数量
      a.first_fljine, --首次提交辅料金额
      a.first_gsshuliang, --首次提交工时数量
      a.first_gsjine, --首次提交工时金额
      a.first_pjshuliang, --首次提交配件数量
      a.first_pjjine, --首次提交配件金额
      a.inserttimeforhis, --首次提交时间
      a.itemtype, --标的类型 C:车、P:财、W:人
      b.itemid as bitemid, --损失标的, --损失标的,
      b.lossapprovalid as blossapprovalid, --定损单号
      c.registno as cregistno, --报案号
      c.businesskey as cbusinesskey --代理业务标识号
from ${owner_1}.tmp_claim_person_car_loss_approval_05 a
  left join ch_zjc.clmbusi_prplcarlossapprovaltrack b
    on a.itemid = b.itemid and a.lossapprovalid = b.lossapprovalid and b.inserttimeforhis < a.inserttimeforhis
  left join ch_zjc.clmbusi_t_edf_taskhis c
    on a.registno = c.registno and a.lossapprovalid = c.businesskey and c.tasktype = 'CarLossApproval' and c.createtime < a.createtime
  where (b.itemid is null or b.lossapprovalid is null) and (c.registno is null or c.businesskey is null)
"


# 车定损基本信息表 临时表 定损员工号     定损员姓名     定损员所属机构  定损类型       定损结束日期
# 车定损基本信息表 临时表 报案号
# 车定损基本信息表 临时表 车牌
query_7="
alter table ${table_inc} add if not exists partition(part_zone='${part_zone}');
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
      ,a.sumlossapproval                                                                        --特别注意，此处要取定损总金额
      ,a.inserttimeforhis                                                                       --插入时间
from ch_zjc.clmbusi_prplcarlossapprovaltrack a
inner join
tmp_nbs_prplcarlossktmtrack b
on a.lossapprovalid = b.lossapprovalid
where a.dml_type <> 'D'
  and a.functype = 'CarLossVerify'
  and a.operatetimeforhis >= b.inserttimeforhis  --车辆核损
union
select b.lossapprovalid                                                                         --定损单id
      ,b.sumverifyloss  as sumlossapproval                                                      --核损总金额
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

insert overwrite table ${table_inc} partition(part_zone='${part_zone}')
select
 a.lossapprovalid                                                 as lossapprovalid
,b.certa_usercode                                                 as certa_usercode
,b.certa_username                                                 as certa_username
,b.certa_comcode                                                  as certa_comcode
,b.lossapprovaltype                                               as lossapprovaltype
,b.lossapprovalenddate                                            as lossapprovalenddate
,b.verifyflag                                                     as verifyflag
,b.verifyenddate                                                  as verifyenddate
,cast(b.firstlossmoney  as decimal(22,9) )                        as firstlossmoney
,cast(b.sumverifyloss  as decimal(22,9) )                         as sumverifyloss
,cast(b.summanhourfee  as decimal(22,9) )                         as summanhourfee
,cast(e.first_verify_loss_money  as decimal(22,9) )               as first_verify_loss_money
,c.registno                                                       as registno
,c.policy_comcode                                                 as policy_comcode
,d.licenseno                                                      as licenseno
,g.a_llocking_flag                                                as a_llocking_flag
,cast(f.a_llocking_loss_money  as decimal(22,9) )                 as a_llocking_loss_money
,i.a_llocking_check_type                                          as a_llocking_check_type
,h.a_llocking_date                                                as a_llocking_date
,j.a_llocking_rule_name                                           as a_llocking_rule_name
,k.a_warning_flag                                                 as a_warning_flag
,l.a_warning_date                                                 as a_warning_date
,k.a_warning_rule_name                                            as a_warning_rule_name
,n.k_flag                                                         as k_flag
,o.k_date                                                         as k_date
,p.k_rule_name                                                    as k_rule_name
,cast(q.first_reduce_loss_money  as decimal(22,9) )               as first_reduce_loss_money
,q.first_reduce_loss_flag                                         as first_reduce_loss_flag
,cast(r.end_reduce_loss_money  as decimal(22,9) )                 as end_reduce_loss_money
,r.end_reduce_loss_flag                                           as end_reduce_loss_flag
,s.task_usercode                                                  as task_usercode
,s.task_usercode_comcode                                          as task_usercode_comcode
,s.isphonestraight                                                as isphonestraight
,t.itemid                                                         as itemid
,t.summaterialfee                                                 as summaterialfee
,u.firstlossapproval_amount                                       as firstlossapproval_amount
,u.first_pjshuliang                                               as first_pjshuliang
,u.lossapprovaltype                                               as track_lossapprovaltype
,u.lossapprovalenddate                                            as track_lossapprovalenddate
,u.comcoded                                                       as track_certa_comcode
,'I'                                                              as etl_stat_cd
,''                                                               as etl_sys_cd
,'claim_car_loss_approval.sh'                                     as etl_job
,'PRPLCARLOSSAPPROVAL'                                            as etl_src
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')           as etl_inst_dttm
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')           as etl_upd_dttm
from
(select lossapprovalid
   from (
         select lossapprovalid from ch_zjc.clmbusi_prplcarlossapproval where to_date(operatetimeforhis)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
         union all
         select lossapprovalid from ch_zjc.clmbusi_prplcarlossapprovaltrack where to_date(operatetimeforhis)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
         union all
         select lossapprovalid from ch_zjc.clmbusi_prplcarlossktmtrack where to_date(orig_etl_systime)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
         union all
         select lossapprovalid from ch_zjc.clmbusi_prplcarmaterialtrack where to_date(operatetimeforhis)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
         union all
         select lossapprovalid from ch_zjc.clmbusi_prplcarrepairfeetrack where to_date(operatetimeforhis)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
         union all
         select lossapprovalid from ch_zjc.clmbusi_prplcarcomponenttrack where to_date(operatetimeforhis)  = date_sub('${currenttime}',1) or 'all' = '${ACTION}'
${UNION} union all
${UNION} select lossapprovalid from ch_zjc.clmbusi_prpllossapprovaldet where to_date(operatetimeforhis)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select lossapprovalid from ch_zjc.clmbusi_prplyizhangtonghis where to_date(orig_etl_systime)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select lossapprovalid from ch_zjc.clmbusi_prplktmcecheckresulttrack where to_date(operatetimeforhis)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select lossapprovalid from ch_zjc.clmbusi_prplktmcecheckresult where to_date(operatetimeforhis)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select lossseqno from ch_zjc.clmbusi_prpllockingrule where to_date(operatetimeforhis)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select businesskey from ch_zjc.clmbusi_t_edf_task where to_date(operatetime)  = date_sub('${currenttime}',1)
${UNION} union all
${UNION} select businesskey from ch_zjc.clmbusi_t_edf_taskhis where to_date(operatetime)  = date_sub('${currenttime}',1)
   ) aa group by lossapprovalid
)a
left join(
          select
                a.lossapprovalid                           as lossapprovalid              --'定损单ID'
               ,a.lossapprovalcode                         as certa_usercode              --'定损人代码'
               ,b.username                                 as certa_username              --'定损人姓名'
               ,b.comcode                                  as certa_comcode               --'定损人所属机构代码'
               ,a.lossapprovaltype                         as lossapprovaltype            --'定损类型 0正常定损1移动定损2后援定损'
               ,a.lossapprovalenddate                      as lossapprovalenddate         --'定损结束日期'
               ,a.verifyflag                               as verifyflag                  --'核损状态'
               ,a.verifyfinaldate                          as verifyenddate               --'核损通过时间'
               ,a.firstlossapproval                        as firstlossmoney              --'初次定损金额'
               ,a.sumverifyloss                            as sumverifyloss               --'核损最终的金额'
               ,a.summanhourfee                            as summanhourfee               --'定损单工时费'
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join ch_zjc.clmbusi_prpduser b
              on a.lossapprovalcode = b.usercode
          where a.dml_type != 'D'
            and b.dml_type != 'D'
          )b
    on a.lossapprovalid = b.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,a.registno                            as registno
              ,b.comcode                             as policy_comcode
          from ( select
                   registno
                  ,lossapprovalid
              from ch_zjc.clmbusi_prpllossapprovaldet
              where dml_type<>'D'
              group by registno, lossapprovalid) a
           inner join ch_zjc.clmbusi_prplregist b
              on a.registno = b.registno
             where b.dml_type <> 'D'
          )c
    on a.lossapprovalid = c.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,b.licenseno                           as licenseno
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join ch_zjc.clmbusi_prplcar b
              on a.itemid = b.itemid
          where a.dml_type != 'D'
              and b.dml_type != 'D'
          )d
    on a.lossapprovalid = d.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,a.sumverifyloss                       as first_verify_loss_money
          from
          (
              select
                   lossapprovalid
                  ,sumverifyloss
                  ,row_number() over(partition by lossapprovalid order by verifyfinaldate) rn
                  from ch_zjc.clmbusi_prplcarlossapprovaltrack
                  where functype = 'CarLossVerify'
                      and verifyflag in ('1', '3')
                      and dml_type != 'D'
          ) a
          where a.rn = 1
          )e
    on a.lossapprovalid = e.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,nvl(b.a_llocking_loss_money,0)        as a_llocking_loss_money
          from
             (select lossseqno as lossapprovalid
                   ,case when sum(checktime)>0 then 1
                    else 0 end as a_llocking_flag
               from ch_zjc.clmbusi_prpllockingrule
               where dml_type <> 'D'
                    and checktype = '0'
                 group by lossseqno) a
          inner join ch_zjc.clmbusi_prplcarlossapproval p
          on a.lossapprovalid = p.lossapprovalid
          inner join ch_zjc.clmbusi_prplclaimlossitems prp
          on p.itemid = prp.itemid
          left join
          (select
               m.lossapprovalid  as lossapprovalid
              ,sum(m.a_llocking_loss_money) as a_llocking_loss_money
             from(select
                        lossseqno as lossapprovalid
                       ,lossitemcode as lossitemcode
                       ,max(losscompanyamount) as a_llocking_loss_money
                   from ch_zjc.clmbusi_prpllockingrule
                   where losscompanyamount > 0
                        and dml_type <> 'D'
                        and checktype = '0'
                        and checktime > 0
                        and checklistitem <>'5'
                        and checklistitem <>'1'
                   group by lossseqno,lossitemcode) m
            group by m.lossapprovalid)b
          on a.lossapprovalid = b.lossapprovalid
          )f
    on a.lossapprovalid = f.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,a.a_llocking_flag                     as a_llocking_flag
          from
             (select lossseqno as lossapprovalid
                   ,case when sum(checktime)>0 then 1
                    else 0 end as a_llocking_flag
               from ch_zjc.clmbusi_prpllockingrule
               where dml_type <> 'D'
                    and checktype = '0'
                 group by lossseqno) a
          inner join ch_zjc.clmbusi_prplcarlossapproval p
          on a.lossapprovalid = p.lossapprovalid
          left join
          (select
               m.lossapprovalid  as lossapprovalid
              ,sum(m.a_llocking_loss_money) as a_llocking_loss_money
             from(select
                        lossseqno as lossapprovalid
                       ,lossitemcode as lossitemcode
                       ,max(losscompanyamount) as a_llocking_loss_money
                   from ch_zjc.clmbusi_prpllockingrule
                   where losscompanyamount > 0
                        and dml_type <> 'D'
                        and checktype = '0'
                        and checktime > 0
                        and checklistitem <>'5'
                   group by lossseqno,lossitemcode) m
            group by m.lossapprovalid)b
          on a.lossapprovalid = b.lossapprovalid
          )g
    on a.lossapprovalid = g.lossapprovalid
left join(
           select
                a.lossseqno                           as lossapprovalid
               ,a.operatetimeforhis                   as a_llocking_date

           from (
               select
                lossseqno
               ,checktype
               ,operatetimeforhis
               ,row_number() over(partition by lossseqno order by operatetimeforhis desc) rn
               from ch_zjc.clmbusi_prpllockingrule
               where checktime > 0
                   and dml_type != 'D' and operatetimeforhis < '${currenttime}'
           ) a
           where a.rn = 1
          )h
    on a.lossapprovalid = h.lossapprovalid
left join(
          select
               a.lossseqno                           as lossapprovalid
              ,'1'                                   as a_llocking_check_type
           from ch_zjc.clmbusi_prpllockingrule a
            where checktype = '0' and dml_type <> 'D'
          group by lossseqno
          )i
    on a.lossapprovalid = i.lossapprovalid
left join(
          select
               a.lossseqno                           as lossapprovalid
              ,concat_ws('/',collect_set(rulename)) as a_llocking_rule_name
          from (
              select
                   lossseqno
                  ,concat
                   (case    when checktype = '0' then '触发'
                            when checktype = '1' then '被触发'
                    end,
                    case    when checklistitem = '1' then '重复性'
                            when checklistitem = '2' then '包含'
                            when checklistitem = '3' then '互斥'
                            when checklistitem = '4' then '即修且换'
                            when checklistitem = '5' then '包含'
                    end
                   ) as rulename
              from ch_zjc.clmbusi_prpllockingrule
              where checktime > 0
                  and dml_type != 'D'
          ) a
          group by lossseqno
          )j
    on a.lossapprovalid = j.lossapprovalid
left join(
           select
                a.lossapprovalid                      as lossapprovalid
               ,'1'                                   as a_warning_flag
               ,concat_ws('/',collect_set(a.rulename)) as a_warning_rule_name
           from ch_zjc.clmbusi_prplyizhangtonghis a
           where a.dml_type != 'D'
           group by a.lossapprovalid
          )k
    on a.lossapprovalid = k.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,a.inserttimeforhis                    as a_warning_date
          from (
              select
                   lossapprovalid
                  ,inserttimeforhis
                  ,row_number() over(partition by lossapprovalid order by inserttimeforhis desc) rn
                   from ch_zjc.clmbusi_prplyizhangtonghis
                   where dml_type != 'D' and inserttimeforhis < '${currenttime}'
                 ) a
          where a.rn = 1
          )l
    on a.lossapprovalid = l.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,'1'                                   as k_flag
          from ch_zjc.clmbusi_prplktmcecheckresulttrack a
          where a.dml_type != 'D'
          and a.checkresult = 'true'
          group by a.lossapprovalid
          )n
    on a.lossapprovalid = n.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,b.operatetimeforhis                   as k_date
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join
          (
              select
                   lossapprovalid
                  ,operatetimeforhis
                  ,row_number() over(partition by lossapprovalid order by operatetimeforhis desc) rn
              from ch_zjc.clmbusi_prplktmcecheckresulttrack
              where checkresult = 'true'
                  and dml_type != 'D'
          )b
          on a.lossapprovalid = b.lossapprovalid
          where a.dml_type != 'D'
              and b.rn = 1
          )o
    on a.lossapprovalid = o.lossapprovalid
left join(
          select
               a.lossapprovalid                      as lossapprovalid
              ,concat_ws('/',collect_set(claimrisk)) as k_rule_name
          from ch_zjc.clmbusi_prplktmcecheckresult a
          where a.checkresult = 'true'
              and a.dml_type != 'D'
          group by a.lossapprovalid
          )p
    on a.lossapprovalid = p.lossapprovalid
left join(
          select
               a.lossapprovalid                                  as lossapprovalid
              ,a.firstlossapproval - b.firstsumverifyloss        as first_reduce_loss_money
              ,case when (a.firstlossapproval - b.firstsumverifyloss) > 0 then 1
                    else 0 end                                   as first_reduce_loss_flag
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join ch_zjc.clmbusi_prplclaimlossitems prp
          on a.itemid = prp.itemid
          inner join
          (
              select
                   lossapprovalid
                  ,verifyfinaldate
                  ,sumverifyloss as firstsumverifyloss
                  ,row_number() over(partition by lossapprovalid order by verifyfinaldate) rn
              from ch_zjc.clmbusi_prplcarlossapprovaltrack
              where functype = 'CarLossVerify'
                  and verifyflag in ('1', '3')
                  and dml_type != 'D'
          ) b
          on a.lossapprovalid = b.lossapprovalid
          where b.rn = 1
              and a.dml_type != 'D'
          )q
    on a.lossapprovalid = q.lossapprovalid
left join(
          select
               a.lossapprovalid                                    as lossapprovalid
              ,b.maxsumlossapproval - a.sumlossapproval            as end_reduce_loss_money
              ,case when (b.maxsumlossapproval - a.sumverifyloss) > 0 then 1
                    else 0 end                                     as end_reduce_loss_flag
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join ch_zjc.clmbusi_prplclaimlossitems prp
          on a.itemid = prp.itemid
          inner join
                (select lossapprovalid
                        ,checkresult
                        ,dml_type
                        ,row_number() over(partition by lossapprovalid order by operatetimeforhis desc) rn
                    from ch_zjc.clmbusi_prplktmcecheckresulttrack
                     where dml_type<>'D'
                     and checkresult = 'true'
                  ) p
          on p.lossapprovalid = a.lossapprovalid
          inner join
               (select lossapprovalid --定损单id
                      ,sumlossapproval as maxsumlossapproval --最大定损总金额
                      ,inserttimeforhis --插入时间
                   from tmp_nbs_prplcarlossapprovaltrack --最大送检金额(20210315日修改)
                 ) b
          on p.lossapprovalid = b.lossapprovalid
           where p.rn = 1
             and a.dml_type<>'D'
          )r
    on a.lossapprovalid = r.lossapprovalid
left join(
          select
               a.businesskey                         as lossapprovalid
              ,a.inbox                               as task_usercode
              ,b.comcode                             as task_usercode_comcode
              ,'0'                                   as isphonestraight
          from
          (
              select
                   businesskey                                                            --代理业务标识
                  ,inbox                                                                  --个人队列
                  ,isphonestraight                                                        --是否电话直赔 0否 1是
                  ,row_number() over(partition by businesskey order by createtime desc) rn   --排序字段
              from ch_zjc.clmbusi_t_edf_task                                           --任务归档表
              where tasktype = 'CarLossApproval'                                       ----任务类型：车辆定损
                  and isphonestraight != '1'
                  and dml_type != 'D'
              union
              select
                   businesskey                                                            --代理业务标识
                  ,inbox                                                                  --个人队列
                  ,isphonestraight                                                        --是否电话直赔 0否 1是
                  ,row_number() over(partition by businesskey order by createtime desc) rn   --排序字段
              from ch_zjc.clmbusi_t_edf_taskhis                                           --任务归档表
              where tasktype = 'CarLossApproval'                                       ----任务类型：车辆定损
                  and isphonestraight != '1'
                  and dml_type != 'D'
          ) a
          inner join ch_zjc.clmbusi_prpduser b
          on a.inbox = b.usercode
          inner join ch_zjc.clmbusi_prplcarlossapproval c
          on a.businesskey = c.lossapprovalid
          where a.rn = 1
              and b.dml_type != 'D'
              and c.dml_type != 'D'
          )s
    on a.lossapprovalid = s.lossapprovalid
left join(
          select a.lossapprovalid                           as lossapprovalid              --'定损单ID'
                ,a.itemid                                   as itemid                      --'损失标的'
                ,a.summaterialfee                           as summaterialfee              --'合计修理辅料费'
          from ch_zjc.clmbusi_prplcarlossapproval a
          inner join ch_zjc.clmbusi_prpduser b
              on a.lossapprovalcode = b.usercode
          where a.dml_type != 'D'
              and b.dml_type != 'D'
          )t
    on a.lossapprovalid = t.lossapprovalid
left join(select b.lossapprovalid                as   lossapprovalid
            ,max(b.lossapprovalenddate)      as lossapprovalenddate
            ,max(b.comcoded)                 as comcoded
            ,max(b.lossapprovaltype)         as lossapprovaltype
            ,max(b.firstlossapproval_amount) as firstlossapproval_amount
            ,max(b.lossapprovalname)         as lossapprovalname
            ,max(b.first_pjshuliang)         as first_pjshuliang
          from (select
                       a.lossapprovalid, --定损单号
                       a.lossapprovalenddate, --定损完成时间
                       a.comcoded, --定损员归属机构
                       a.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
                       a.firstlossapproval_amount, --初次定损金额（首次提交金额）
                       a.lossapprovalname,
                       a.first_pjshuliang --首次提交配件数量
                       from ${owner_1}.tmp_claim_person_car_loss_approval_06 a
                       union all
                       select
                       a.lossapprovalid, --定损单号
                       a.lossapprovalenddate, --定损完成时间
                       a.comcoded, --定损员归属机构
                       a.lossapprovaltype, --定损类型0正常定损1移动定损2后援定损
                       a.firstlossapproval_amount, --初次定损金额（首次提交金额）
                       a.lossapprovalname,
                       a.first_pjshuliang --首次提交配件数量
                 from ${owner_1}.tmp_claim_person_car_loss_approval_07 a
		  ) b group by lossapprovalid
          )u
    on a.lossapprovalid = u.lossapprovalid

"

query_8="
alter table ${owner_1}.claim_car_loss_approval add if not exists partition(part_zone='$part_zone');
insert overwrite table ${owner_1}.claim_car_loss_approval partition(part_zone='$part_zone')
select
      a.lossapprovalid
      ,a.certa_usercode
      ,a.certa_username
      ,a.certa_comcode
      ,a.lossapprovaltype
      ,a.lossapprovalenddate
      ,a.verifyflag
      ,a.verifyenddate
      ,a.firstlossmoney
      ,a.sumverifyloss
      ,a.summanhourfee
      ,a.first_verify_loss_money
      ,a.registno
      ,a.policy_comcode
      ,a.licenseno
      ,a.a_llocking_flag
      ,a.a_llocking_loss_money
      ,a.a_llocking_check_type
      ,a.a_llocking_date
      ,a.a_llocking_rule_name
      ,a.a_warning_flag
      ,a.a_warning_date
      ,a.a_warning_rule_name
      ,a.k_flag
      ,a.k_date
      ,a.k_rule_name
      ,a.first_reduce_loss_money
      ,a.first_reduce_loss_flag
      ,a.end_reduce_loss_money
      ,a.end_reduce_loss_flag
      ,a.task_usercode
      ,a.task_usercode_comcode
      ,a.isphonestraight
      ,a.itemid
      ,a.summaterialfee
      ,a.firstlossapproval_amount
      ,a.first_pjshuliang
      ,a.track_lossapprovaltype
      ,a.track_lossapprovalenddate
      ,a.track_certa_comcode
      ,a.etl_stat_cd
      ,a.etl_sys_cd
      ,a.etl_job
      ,a.etl_src
      ,a.etl_inst_dttm
      ,a.etl_upd_dttm
from ${table}  a
left join (
           select
                  lossapprovalid
                 ,certa_usercode
                 ,certa_username
                 ,certa_comcode
                 ,lossapprovaltype
                 ,lossapprovalenddate
                 ,verifyflag
                 ,verifyenddate
                 ,firstlossmoney
                 ,sumverifyloss
                 ,summanhourfee
                 ,first_verify_loss_money
                 ,registno
                 ,policy_comcode
                 ,licenseno
                 ,a_llocking_flag
                 ,a_llocking_loss_money
                 ,a_llocking_check_type
                 ,a_llocking_date
                 ,a_llocking_rule_name
                 ,a_warning_flag
                 ,a_warning_date
                 ,a_warning_rule_name
                 ,k_flag
                 ,k_date
                 ,k_rule_name
                 ,first_reduce_loss_money
                 ,first_reduce_loss_flag
                 ,end_reduce_loss_money
                 ,end_reduce_loss_flag
                 ,task_usercode
                 ,task_usercode_comcode
                 ,isphonestraight
                 ,itemid
                 ,summaterialfee
                 ,firstlossapproval_amount
                 ,first_pjshuliang
                 ,track_lossapprovaltype
                 ,track_lossapprovalenddate
                 ,track_certa_comcode
                 ,etl_stat_cd
                 ,etl_sys_cd
                 ,etl_job
                 ,etl_src
                 ,etl_inst_dttm
                 ,etl_upd_dttm
        from ${table_inc} where part_zone = '${part_zone}'
          )b
    on a.lossapprovalid = b.lossapprovalid
    where a.part_zone = '${part_zone_yesterday}' and b.lossapprovalid is null
union all
select
       lossapprovalid
      ,certa_usercode
      ,certa_username
      ,certa_comcode
      ,lossapprovaltype
      ,lossapprovalenddate
      ,verifyflag
      ,verifyenddate
      ,firstlossmoney
      ,sumverifyloss
      ,summanhourfee
      ,first_verify_loss_money
      ,registno
      ,policy_comcode
      ,licenseno
      ,a_llocking_flag
      ,a_llocking_loss_money
      ,a_llocking_check_type
      ,a_llocking_date
      ,a_llocking_rule_name
      ,a_warning_flag
      ,a_warning_date
      ,a_warning_rule_name
      ,k_flag
      ,k_date
      ,k_rule_name
      ,first_reduce_loss_money
      ,first_reduce_loss_flag
      ,end_reduce_loss_money
      ,end_reduce_loss_flag
      ,task_usercode
      ,task_usercode_comcode
      ,isphonestraight
      ,itemid
      ,summaterialfee
      ,firstlossapproval_amount
      ,first_pjshuliang
      ,track_lossapprovaltype
      ,track_lossapprovalenddate
      ,track_certa_comcode
      ,etl_stat_cd
      ,etl_sys_cd
      ,etl_job
      ,etl_src
      ,etl_inst_dttm
      ,etl_upd_dttm
from ${table_inc} where part_zone = '${part_zone}'
"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
#Shlog "INFO" "query_2-1.取出首次提交配件数据"   ${logfile}
#Shlog "INFO" "query_2-2.取出首次提交工时数据"   ${logfile}
#Shlog "INFO" "query_2-3.取出首次提交辅料数据"   ${logfile}
#Insert_Overwrite "${query_2}" "${tmp_table_3}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_3-取出task首次提交相关数据"   ${logfile}
#Insert_Overwrite "${query_3}" "${tmp_table_4}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_4-取出taskhis首次提交相关数据"   ${logfile}
#Insert_Overwrite "${query_4}" "${tmp_table_5}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_5-取出符合task条件数据"   ${logfile}
#Insert_Overwrite "${query_5}" "${tmp_table_6}" "${logfile}" "${source_para}"
#
#Shlog "INFO" "query_6-取出符合taskhis条件数据"   ${logfile}
#Insert_Overwrite "${query_6}" "${tmp_table_7}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-生成增量落地表"   ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "query_8-生成全量落地表"   ${logfile}
Insert_Partition "${query_8}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "CLAIM_CAR_LOSS_APPROVAL.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(车)-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


