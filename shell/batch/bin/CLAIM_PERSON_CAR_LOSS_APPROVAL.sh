#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_CAR_LOSS_APPROVAL.sh
#脚本功能:      2021-01-07 1,移动定损使用率
#                          2,人伤反嫁接触发金额及清单设计宽表
#编写人  :      chengyang
#编写日期:      2020-12-23 初次编写的日期           
#修改记录:                  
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

owner_1="ch_zzt_zhlp" ##脚本所落地库定义


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_1="${owner_1}.tmp_claim_person_car_loss_approval_01"
tmp_table_2_1="${owner_1}.tmp_claim_person_car_loss_approval_02_01"
tmp_table_2_2="${owner_1}.tmp_claim_person_car_loss_approval_02_02"
tmp_table_2="${owner_1}.tmp_claim_person_car_loss_approval_02"
tmp_table_3="${owner_1}.tmp_claim_person_car_loss_approval_03"
tmp_table_4="${owner_1}.tmp_claim_person_car_loss_approval_04"
tmp_table_5="${owner_1}.tmp_claim_person_car_loss_approval_05"
tmp_table_6="${owner_1}.tmp_claim_person_car_loss_approval_06"
tmp_table_7="${owner_1}.tmp_claim_person_car_loss_approval_07"
table="${owner_1}.claim_person_car_loss_approval"

#############################
# 输出日志
# 日志路径： eg:..../bigdata_zhlp/zhlp/log/20190420/Develope_Templatel.12345.log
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
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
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

#反嫁接触犯风险 tmp_claim_person_car_loss_approval_02
query_1=" 
insert overwrite table ${owner_1}.tmp_claim_person_car_loss_approval_02_01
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
            ) p
  where p.rn = 1
  ) a
lateral view explode(split(rulecode,',')) myTable as rulecode_2
) p
inner join ch_zjc.clmbusi_prpdconfig prpdconfig 
on p.rulecode_2 = prpdconfig.codetype
;
insert overwrite table ${owner_1}.tmp_claim_person_car_loss_approval_02_02
select distinct p.registno, prpdconfig.codecname
from (
select registno,rulecode_2 from (
select p1.registno,rulecode
   from (select registno, --报案号
                replace (tiggergraftfactors,'\'','') as rulecode, --规则代码
                row_number() over(partition by registno order by operatetimeforhis desc) nn --排序字段
           from ch_zjc.clmbusi_prplreversegraftruleinfo --自定义反嫁接规则集表
          where sumgraftrulescore >= 70
            and dml_type <> 'D') p1
  where p1.nn = 1
  )a
lateral view explode(split(rulecode,',')) myTable as rulecode_2	
) p
inner join ch_zjc.clmbusi_prpdconfig prpdconfig 
on p.rulecode_2 = prpdconfig.codecode
where prpdconfig.dml_type <> 'D'
  and prpdconfig.codetype = 'COSTOMGRAFTFACTOR'
;
insert overwrite table ${owner_1}.tmp_claim_person_car_loss_approval_02
select registno,codecname from ${owner_1}.tmp_claim_person_car_loss_approval_02_01
union 
select registno,codecname from ${owner_1}.tmp_claim_person_car_loss_approval_02_02
;
"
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

#宽表数据插入临时表
query_7="
select prplclaimlossitems.registno                                     as registno              --报案号
      ,prplclaimlossitems.actuallicenseno                              as actuallicenseno       --实际车牌号
      ,prplpersonlossapproval.lossapprovalid                           as lossapprovalid        --定损单id
      ,prplpersonlossapproval.verifyenddate                            as verifyenddate         --最终核损完成日期
      ,prplpersonlossapproval.lossapprovalcode                         as lossapprovalcode      --定损员代码
      ,cast(prplpersonlossapproval.sumverifyloss as decimal(22,9))     as sumverifyloss         --核损总金额
      ,prplpersonlossapproval.verifyflag                               as verifyflag            --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损
      ,''                                                              as username         
      ,''                                                              as comcode          
      ,''                                                              as mobile           
      ,''                                                              as lossapprovalenddate                  
      ,''                                                              as firstlossapproval_amount             
      ,''                                                              as first_pjshuliang                     
      ,''                                                              as lossapprovaltype                     
  from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval --人伤定核损任务主表
 inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与涉案标的关联表
    on prplpersonlossapproval.itemid = prplclaimlossitems.itemid
 where prplpersonlossapproval.dml_type <> 'D'
   and prplclaimlossitems.dml_type <> 'D'
   
 union all

select ''                                                              as registno              --报案号
      ,''                                                              as actuallicenseno       --实际车牌号
      ,prplpersonlossapproval.lossapprovalid                           as lossapprovalid        --定损单id
      ,''                                                              as verifyenddate         --最终核损完成日期
      ,''                                                              as lossapprovalcode      --定损员代码
      ,0                                                               as sumverifyloss         --核损总金额
      ,''                                                              as verifyflag            --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损
      ,prpduser.username                                               as username         
      ,prpduser.comcode                                                as comcode          
      ,prpduser.mobile                                                 as mobile     
      ,''                                                              as lossapprovalenddate                  
      ,''                                                              as firstlossapproval_amount             
      ,''                                                              as first_pjshuliang       
      ,''                                                              as lossapprovaltype       
  from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval --人伤定核损任务主表
 inner join ch_zjc.clmbusi_prpduser prpduser --员工代码表
    on prplpersonlossapproval.lossapprovalcode = prpduser.usercode
 where prpduser.dml_type <> 'D'

union all

select ''                                                              as registno              --报案号
      ,''                                                              as actuallicenseno       --实际车牌号
      ,aaa.lossapprovalid                                              as lossapprovalid        --定损单id
      ,''                                                              as verifyenddate         --最终核损完成日期
      ,''                                                              as lossapprovalcode      --定损员代码
      ,0                                                               as sumverifyloss         --核损总金额
      ,''                                                              as verifyflag            --核损标志 0初始值 1通过 2不通过 3自动核损通过 8已经被核损过 9待核损
      ,aaa.lossapprovalname                                            as username         
      ,aaa.comcoded                                                    as comcode          
      ,''                                                              as mobile     
      ,aaa.lossapprovalenddate                                         as lossapprovalenddate                  
      ,aaa.firstlossapproval_amount                                    as firstlossapproval_amount             
      ,aaa.first_pjshuliang                                            as first_pjshuliang       
      ,aaa.lossapprovaltype                                            as lossapprovaltype       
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
       from ${owner_1}.tmp_claim_person_car_loss_approval_07 a)
aaa 
"

#数据写入正式宽表
query_8="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select  
       max(registno)                                           as registno          
      ,max(actuallicenseno)                                    as actuallicenseno   
      ,lossapprovalid                                          as lossapprovalid    
      ,max(verifyenddate)                                      as verifyenddate     
      ,max(lossapprovalcode)                                   as lossapprovalcode  
      ,max(sumverifyloss)                                      as sumverifyloss     
      ,max(verifyflag)                                         as verifyflag        
      ,max(username)                                           as username         
      ,max(comcode)                                            as comcode          
      ,max(mobile)                                             as mobile  
      ,max(lossapprovalenddate)                                as lossapprovalenddate  
      ,max(firstlossapproval_amount)                           as firstlossapproval_amount  
      ,max(first_pjshuliang)                                   as first_pjshuliang  
      ,max(lossapprovaltype)                                   as lossapprovaltype  
      ,'I'                                                     as etl_stat_cd   
      ,''                                                      as etl_sys_cd    
      ,'CLAIM_PERSON_CAR_LOSS_APPROVAL.sh'                     as etl_job       
      ,''                                                      as etl_src       
      ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')    as etl_inst_dttm 
      ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')    as etl_upd_dttm  
from ${owner_1}.tmp_claim_person_car_loss_approval_01 
group by lossapprovalid;
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-反嫁接触犯风险"   ${logfile}
Insert_Partition "${query_1}" "${logfile}" "${tmp_table_2}" "${source_para}"

Shlog "INFO" "query_2-1.取出首次提交配件数据"   ${logfile}
Shlog "INFO" "query_2-2.取出首次提交工时数据"   ${logfile}
Shlog "INFO" "query_2-3.取出首次提交辅料数据"   ${logfile}
Insert_Overwrite "${query_2}" "${tmp_table_3}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-取出task首次提交相关数据"   ${logfile}
Insert_Overwrite "${query_3}" "${tmp_table_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-取出taskhis首次提交相关数据"   ${logfile}
Insert_Overwrite "${query_4}" "${tmp_table_5}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-取出符合task条件数据"   ${logfile}
Insert_Overwrite "${query_5}" "${tmp_table_6}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-取出符合taskhis条件数据"   ${logfile}
Insert_Overwrite "${query_6}" "${tmp_table_7}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-宽表数据插入临时表"   ${logfile}
Insert_Overwrite "${query_7}" "${tmp_table_1}" "${logfile}" "${source_para}"

#插入最终宽表
Shlog "INFO" "query_8-宽表-数据融合到分区表"   ${logfile}
Insert_Partition "${query_8}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "CLAIM_PERSON_CAR_LOSS_APPROVAL.sh"   ${logfile}
Shlog "INFO" "宽表- 2021-01-07 1,移动定损使用率，2,人伤反嫁接触发金额及清单设计宽表"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


