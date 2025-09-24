#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_REGIST_BASE_INFO_02.sh
#脚本功能:      2021-01-07 线上结案案件,移动APP理算
#编写人  :      chengyang
#编写日期:      2020-12-18
#修改记录:
# sh CLAIM_REGIST_BASE_INFO_02.sh -s 2020-09-17 -e 2020-09-17 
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

owner_1="ch_zzt_zhlp"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_regist_base_info_02_01"
table_tmp_2="${owner_1}.tmp_claim_regist_base_info_02_02"
table_tmp_3="${owner_1}.tmp_claim_regist_base_info_02_03"
table_tmp_4="${owner_1}.tmp_claim_regist_base_info_02_04"
table_tmp_5="${owner_1}.tmp_claim_regist_base_info_02_05"
table_tmp_6="${owner_1}.tmp_claim_regist_base_info_02_06"
table_tmp_7="${owner_1}.tmp_claim_regist_base_info_02_07"
table_tmp_8="${owner_1}.tmp_claim_regist_base_info_02_08"
table_tmp_9="${owner_1}.tmp_claim_regist_base_info_02_09"
table_tmp_10="${owner_1}.tmp_claim_regist_base_info_02_10"

table="${owner_1}.claim_regist_base_info_02"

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
#提取整案数据 到临时中间表  table_tmp_2   tmp_claim_regist_base_info_02_02
query_1="
select b.registno,b.endcasedate from ch_zjc.clmbusi_prplclaim b
left join
(
select distinct (registno) as registno  from ch_zjc.clmbusi_prplclaim 
 where casetype not in ('0','1','2','3') or recancelflag is not null or casetype is null and dml_type<>'D'
) c
on b.registno = c.registno
where b.dml_type<>'D' and c.registno is null
"

#取出总估损金额 table_tmp_3   tmp_claim_regist_base_info_02_03
query_2="
select registno, --报案号
       sum(sumclaim) as sumclaim --总估损金额
  from ch_zjc.clmbusi_prplclaimloss
 where dml_type <> 'D'
 group by registno
"

#取出核赔通过、状态有效、计算书发起方式不为14的数据  table_tmp_4   tmp_claim_regist_base_info_02_04
query_3="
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

#取出task表查勘节点数据 table_tmp_5   tmp_claim_regist_base_info_02_05
query_4="
select registno, --报案号
       tasktype, --任务类型 Check:查勘节点
       endtime --任务完成时间
  from ch_zjc.clmbusi_t_edf_task
 where tasktype = 'Check'
   and dml_type <> 'D'
 group by registno,tasktype,endtime
"

#取出taskhis表查勘节点数据 table_tmp_6  tmp_claim_regist_base_info_02_06
query_5="
select registno, --报案号
       tasktype, --任务类型 Check:查勘节点
       endtime --任务完成时间
  from ch_zjc.clmbusi_t_edf_taskhis
 where tasktype = 'Check'
   and dml_type <> 'D'
 group by registno,tasktype,endtime
"

#创建task关联临时表，并取出总估损金额  table_tmp_7  tmp_claim_regist_base_info_02_07
query_6="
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
"

#创建taskhis关联临时表，并取出总估损金额  table_tmp_8  tmp_claim_regist_base_info_02_08
query_7="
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
"

#从task表取出不大于查勘节点任务完成时间数据 table_tmp_9  tmp_claim_regist_base_info_02_09
query_8="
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
from ${owner_1}.tmp_claim_regist_base_info_02_07 a
    left join ${owner_1}.tmp_claim_regist_base_info_02_05 b
    on a.registno = b.registno
        and b.endtime > a.endtime
where b.registno is null
"

#从taskhis表取出不大于查勘节点任务完成时间数据 table_tmp_10  tmp_claim_regist_base_info_02_10
query_9="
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
  from ${owner_1}.tmp_claim_regist_base_info_02_08 a
  left join ${owner_1}.tmp_claim_regist_base_info_02_06 b
    on a.registno = b.registno and b.endtime > a.endtime
 where b.registno is null
"

#宽表数据插入临时表  table_tmp_1  tmp_claim_regist_base_info_02_1
query_10="
select 
prplclaim.registno                                  as registno --报案号
,''                                                 as policy_comcode --承保机构
,''                                                 as check_comcode --查勘机构
,t_edf_task_taskhis.isphonestraight                   as isphonestraight
,prplclaim.endcasedate                              as endcasedate --结案日期
,''                                                 as canceldate
,''                                                 as usercode                    
,''                                                 as username
,''                                                 as endtimeli
,''                                                 as iscanautocompensate
,''                                                 as isnewappsubmitcompensate
,0                                                  as sumclaim
from ${owner_1}.tmp_claim_regist_base_info_02_02 prplclaim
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
,''                                                 as policy_comcode --承保机构
,''                                                 as check_comcode --查勘机构
,prplaccidentinfo.isphonestraight                   as isphonestraight
,''                                                 as endcasedate --结案日期
,prplregist.canceldate                              as canceldate
,''                                                 as usercode                    
,''                                                 as username                     
,''                                                 as endtimeli
,''                                                 as iscanautocompensate
,''                                                 as isnewappsubmitcompensate
,0                                                  as sumclaim
from ch_zjc.clmbusi_prplregist prplregist --案件基本信息表
inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated --事故案件关联信息表
on prplregist.registno = prplaccidentcaserelated.registno
inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
where prplregist.dml_type<>'D'
and prplaccidentcaserelated.dml_type<>'D'
and prplaccidentinfo.dml_type<>'D'

union all

select 
aaa.registno                                        as registno --报案号
,''                                                 as policy_comcode
,aaa.ckcomcode                                      as check_comcode --查勘机构
,''                                                 as isphonestraight             
,''                                                 as endcasedate                 
,''                                                 as canceldate                  
,aaa.usercode                                       as usercode                    
,aaa.username                                       as username                                        
,aaa.endtimeli                                      as endtimeli                   
,aaa.iscanautocompensate                            as iscanautocompensate         
,aaa.isnewappsubmitcompensate                       as isnewappsubmitcompensate    
,aaa.sumclaim                                       as sumclaim                    
 from (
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
) aaa

union all

select 
prplregist.registno                                 as registno --报案号
,prplregist.comcode                                 as policy_comcode
,''                                                 as check_comcode
,''                                                 as isphonestraight             
,''                                                 as endcasedate                 
,''                                                 as canceldate                  
,''                                                 as usercode                    
,''                                                 as username                                      
,''                                                 as endtimeli                   
,''                                                 as iscanautocompensate         
,''                                                 as isnewappsubmitcompensate    
,0                                                  as sumclaim                    
from ch_zjc.clmbusi_prplregist prplregist
where prplregist.dml_type <> 'D'
"

#数据插入宽表
query_11="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
registno                                   as registno --报案号 
,max(policy_comcode)                       as policy_comcode --承保机构
,max(check_comcode)                        as check_comcode --查勘机构
,max(isphonestraight)                      as isphonestraight
,max(endcasedate)                          as endcasedate --结案日期
,max(canceldate)                           as canceldate
,max(usercode)                             as usercode
,max(username)                             as username
,max(endtimeli)                            as endtimeli
,max(iscanautocompensate)                  as iscanautocompensate
,max(isnewappsubmitcompensate)             as isnewappsubmitcompensate
,max(sumclaim)                             as sumclaim
,''                                        as etl_stat_cd    
,''                                        as etl_sys_cd     
,''                                        as etl_job        
,''                                        as etl_src        
,''                                        as etl_inst_dttm  
,''                                        as etl_upd_dttm   
from ${owner_1}.tmp_claim_regist_base_info_02_01 
group by registno
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-提取整案数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-取出总估损金额 到临时中间表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_3}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-取出核赔通过、状态有效、计算书发起方式不为14的数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-取出task表查勘节点数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_4}" "${table_tmp_5}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-取出taskhis表查勘节点数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_5}" "${table_tmp_6}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-创建task关联临时表，并取出总估损金额 到临时中间表"   ${logfile}
Insert_Overwrite "${query_6}" "${table_tmp_7}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-创建taskhis关联临时表，并取出总估损金额 到临时中间表"   ${logfile}
Insert_Overwrite "${query_7}" "${table_tmp_8}" "${logfile}" "${source_para}"

Shlog "INFO" "query_8-从task表取出不大于查勘节点任务完成时间数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_8}" "${table_tmp_9}" "${logfile}" "${source_para}"

Shlog "INFO" "query_9-从taskhis表取出不大于查勘节点任务完成时间数据 到临时中间表"   ${logfile}
Insert_Overwrite "${query_9}" "${table_tmp_10}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10-宽表数据插入临时表 到临时中间表"   ${logfile}
Insert_Overwrite "${query_10}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_11-宽表-案件基本信息 字段融合到分区表"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_REGIST_BASE_INFO_02.sh"   ${logfile}
Shlog "INFO" "宽表-案件基本信息-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

