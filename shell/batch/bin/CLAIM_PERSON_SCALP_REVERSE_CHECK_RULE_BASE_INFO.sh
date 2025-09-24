#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh
#脚本功能:      人伤反黄牛反嫁接检测规则基本信息
#编写人  :      chengyang
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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

delete_part_zone=`date -d "$v_end_date -7 day" +%Y%m%d`

owner_1=${CH_ZZT_ZHLP}


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table_1="${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_01"
tmp_table_2="${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02"
table="${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO"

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

#各费用参考金额
query_1="
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.sumscalperrulescore as score --规则集评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname as rulename --规则名称
      ,'2' as flag --数据来源标识 1.反嫁接风险因子信息表 2.反黄牛介入后规则集
      ,'af'
      ,aaa.ishighrisk --新模型高风险标签
      ,aaa.itemid
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.sumscalperrulescore --规则集评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
      ,aa.ishighrisk --新模型高风险标签
      ,aa.itemid
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.sumscalperrulefactor,'\'','') as sumscalperrulefactor --规则代码(删除字段里面所有单引号)
      ,a.sumscalperrulescore --规则集评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
      ,a.ishighrisk --新模型高风险标签
      ,a.itemid
  from ch_zjc.clmbusi_prplantiscalper a --反黄牛介入后规则集
 where a.dml_type <> 'D') aa
lateral view explode(split(aa.sumscalperrulefactor,',')) myTable as rulecode) aaa
left join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codecode
where lower(b.codetype) = 'costomscalperfactor_af' --人伤反黄牛
and b.dml_type <> 'D'
"

query_2="
select aaa.id --主键
      ,aaa.registno --报案号
      ,aaa.rulecode --规则代码
      ,aaa.sumgraftrulescore as score --规则集评分
      ,aaa.inserttimeforhis --插入时间
      ,aaa.operatetimeforhis --更新时间
      ,b.codecname as rulename --规则名称
      ,'2' as flag --数据来源标识 1.反嫁接风险因子信息表 2.自定义反嫁接规则集表
      ,'raf'
      ,aaa.ishighrisk --新模型高风险标签
      ,aaa.itemid
    from (
select aa.id --主键
      ,aa.registno --报案号
      ,rulecode --规则代码
      ,aa.sumgraftrulescore --规则集评分
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
      ,aa.ishighrisk --新模型高风险标签
      ,aa.itemid
    from (
select a.id --主键
      ,a.registno --报案号
      ,replace(a.tiggergraftfactors,'\'','') as tiggergraftfactors --规则代码(删除字段里面所有单引号)
      ,a.sumgraftrulescore --规则集评分
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
      ,a.ishighrisk --新模型高风险标签
      ,a.itemid
  from ch_zjc.clmbusi_prplreversegraftruleinfo a --自定义反嫁接规则集表
 where a.dml_type <> 'D') aa
lateral view explode(split(aa.tiggergraftfactors,',')) myTable as rulecode) aaa
left join ch_zjc.clmbusi_prpdconfig b --规则集表码表
on aaa.rulecode = b.codecode
where lower(b.codetype) = 'costomgraftfactor' --人伤反嫁接
and b.dml_type <> 'D'
"

query_3="
drop table if exists ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO;
create table ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO stored as parquet as 
select 
Id              
,Regist_No       
,Rule_Cd         
,Score           
,Inserthis_Dttm  
,Operaterhis_Dttm
,Rule_Nm         
,Etl_Src_Cd      
,Etl_Src_Type   
,'I'                                                                         as etl_stat_cd                 --数据状态代码
,''                                                                          as etl_sys_cd                  --数据来源系统代码
,'CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh'                        as etl_job                     --Etl脚本名
,'clmbusi_prplreversegraftinfo'                                              as etl_src                     --源表名
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间
,ishighrisk                                                                  as ishighrisk                --新模型高风险标签
,itemid                                                                      as itemid

from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_01 
"

#新模型
query_4="
drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02;
create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 stored as parquet as 
select registno
      ,itemid
      ,nodetype
      ,rulename
      ,risklevel
      ,'1' as flag  --1 规则触发   2 模型触发
      ,operatetimeforhis
      ,inserttimeforhis
      ,nodetype as stage
from ch_zjc.clmbusi_prplriskrespruleinfotrack --反欺诈风险结果规则信息表   --改为track表
where dml_type<>'D'
union  
select registno
      ,itemid
      ,nodetype
      ,case when stage in ('fjjTrace','fjj') then concat_ws('','此案件为嫁接高风险案件，嫁接欺诈概率>',prob,'%，请注意核实案件真实性。') 
            when stage = 'fhn' then concat_ws('','此人伤为黄牛介入高风险案件，黄牛介入概率>',prob,'%，请注意代理人资格审查和信息录入。') 
       else '触发两反新模型规则' end as rulename
      ,risklevel
      ,'2' as flag  --1 规则触发   2 模型触发
      ,operatetimeforhis
      ,inserttimeforhis
      ,stage
from (
     select a.registno
            ,a.itemid 
            ,a.ishighrisk as  risklevel
            ,a.operatetimeforhis 
            ,a.inserttimeforhis 
            ,a.stage 
            ,CAST(ROUND(a.prob*100,2) AS string) as prob
            ,case when b.persontracephasename = '人伤调解' then 'perm'
                  when b.persontracephasename = '人伤定损' then 'wound'
                  when a.stage in ('fjjTrace','fhn')       then 'pert'
             else a.stage end as nodetype
           from ch_zjc.clmbusi_prplantiscalpergraftresult a --反嫁接反黄牛预测结果表
     left join (select persontracephasename,trackid from ch_zjc.clmbusi_prplpersontracetrack where dml_type <> 'D') b --理赔涉案人员标的医疗跟踪情况记录轨迹表
             on a.trackid = b.trackid
     where a.dml_type <> 'D'
     )aa
"


#老模型-反嫁接 触发规则
# query_5="
# drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03;
# create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03 stored as parquet as 
#       select p1.regist_no,concat_ws('/',collect_set(b.Rule_Nm)) as Rule_Nm,p1.Rule_Cd,p1.itemid,p1.Operaterhis_Dttm
#  from (select regist_no, --报案号
#               Rule_Nm,
#               Rule_Cd,
#               Operaterhis_Dttm,
#               itemid,
#               ishighrisk,
#               Etl_Src_Cd,
#               Etl_Src_Type,
#               row_number() over(partition by itemid order by Operaterhis_Dttm desc) nn --排序字段
#          from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --自定义反嫁接规则集表
#         where to_date(Operaterhis_Dttm) = date_sub('${currenttime}',1)
#           and Etl_Src_Cd = '2' and Etl_Src_Type = 'raf' ) p1
#  inner join ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO b
#           on p1.itemid = b.itemid and p1.Operaterhis_Dttm = b.Operaterhis_Dttm
#         where p1.nn =1 and p1.ishighrisk = '1' and b.Etl_Src_Cd = '2' and b.Etl_Src_Type = 'raf'
# group by p1.regist_no,p1.Rule_Cd,p1.itemid,p1.Operaterhis_Dttm
# "

#老模型-反嫁接 不触发规则
# query_6="
# drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_04;
# create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_04 stored as parquet as 
#       select distinct p1.regist_no, p1.Rule_Nm,p1.Rule_Cd,p1.itemid
#  from (select regist_no, --报案号
#               Rule_Nm,
#               Rule_Cd,
#               itemid,
#               row_number() over(partition by itemid order by Operaterhis_Dttm desc) nn --排序字段
#          from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --自定义反嫁接规则集表
#         where Etl_Src_Cd ='2' and Etl_Src_Type = 'raf' 
#         and to_date(Operaterhis_Dttm) = date_sub('${currenttime}',1)) p1
#      where p1.nn =1
# "

#老模型-反黄牛 触发规则
# query_7="
# drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_05;
# create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_05 stored as parquet as 
#       select p1.regist_no,concat_ws('/',collect_set(b.Rule_Nm)) as Rule_Nm,p1.Rule_Cd,p1.itemid,p1.Operaterhis_Dttm
#  from (select regist_no, --报案号
#               Rule_Nm,
#               Rule_Cd,
#               Operaterhis_Dttm,
#               itemid,
#               Etl_Src_Type,
#               Etl_Src_Cd,
#               ishighrisk,
#               row_number() over(partition by itemid order by Operaterhis_Dttm desc) nn --排序字段
#          from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --自定义反嫁接规则集表
#         where to_date(Operaterhis_Dttm) = date_sub('${currenttime}',1)
#           and Etl_Src_Type = 'af' and Etl_Src_Cd = '2' ) p1
#  inner join ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO b
#           on p1.itemid = b.itemid and p1.Operaterhis_Dttm = b.Operaterhis_Dttm
#         where p1.nn =1 and p1.ishighrisk = '1' and b.Etl_Src_Type = 'af' and b.Etl_Src_Cd = '2'
# group by p1.regist_no,p1.Rule_Cd,p1.itemid,p1.Operaterhis_Dttm
# "

# #老模型-反黄牛 不触发规则
# query_8="
# drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_06;
# create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_06 stored as parquet as 
#       select distinct p1.regist_no, p1.Rule_Nm,p1.Rule_Cd,p1.itemid
#  from (select regist_no, --报案号
#               Rule_Nm,
#               Rule_Cd,
#               itemid,
#               row_number() over(partition by itemid order by Operaterhis_Dttm desc) nn --排序字段
#          from ${owner_1}.CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO --自定义反嫁接规则集表
#         where Etl_Src_Cd ='2' and Etl_Src_Type = 'af' 
#         and to_date(Operaterhis_Dttm) = date_sub('${currenttime}',1)) p1
#      where p1.nn =1
# "

#新模型-反嫁接 触发规则
query_9="
drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07;
create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07 stored as parquet as 
select distinct registno,itemid,rulename,nodetype,operatetimeforhis from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename --规则名称
                  ,nodetype
                  ,risklevel
                  ,stage
                  ,flag
                  ,operatetimeforhis
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反嫁接反黄牛预测结果表
            where to_date(operatetimeforhis) = date_sub('${currenttime}',1)
              and stage like 'fjj%'  and flag = '2'
              and risklevel='1' 
              and nodetype in ('wound','perm','pert','appenw')) p1
where p1.rn=1 
union 
select p1.registno,p1.itemid,concat_ws('/',collect_set(b.rulename)) as rulename,p1.nodetype,p1.operatetimeforhis from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename  --规则名称
                  ,nodetype
                  ,operatetimeforhis
                  ,risklevel
                  ,flag
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反欺诈风险结果规则信息表
            where to_date(operatetimeforhis) = date_sub('${currenttime}',1)
              and (rulename like '%人伤反嫁接%' or rulename like '%RQZ%' or rulename like '%RJJ%')
              and flag = '1' 
              and risklevel='H'
              and nodetype in ('wound','perm','pert','appenw')) p1
inner join ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 b
        on p1.registno = b.registno and p1.operatetimeforhis = b.operatetimeforhis
where p1.rn=1 
and b.risklevel = 'H' and (b.rulename like '%人伤反嫁接%' or b.rulename like '%RQZ%' or b.rulename like '%RJJ%') and b.flag = '1'
and b.nodetype in ('wound','perm','pert','appenw')
group by p1.registno,p1.itemid,p1.nodetype,p1.operatetimeforhis
"

#新模型-反嫁接/反黄牛 不触发规则
query_10="
drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_08;
create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_08 stored as parquet as 
select distinct registno,itemid,rulename from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename --规则名称
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反嫁接反黄牛预测结果表
            where  flag = '2'--反嫁接跟踪阶段
            and to_date(operatetimeforhis) = date_sub('${currenttime}',1)) p1
where p1.rn=1
union 
select distinct registno,itemid,rulename from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename  --规则名称
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反欺诈风险结果规则信息表
            where  flag = '1'
            and to_date(operatetimeforhis) = date_sub('${currenttime}',1)) p1
where p1.rn=1
"

#新模型-反黄牛 触发规则
query_11="
drop table if exists ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_09;
create table ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_09 stored as parquet as 
select distinct registno,itemid,rulename,nodetype,operatetimeforhis from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename --规则名称
                  ,nodetype
                  ,risklevel
                  ,flag
                  ,stage
                  ,operatetimeforhis
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反嫁接反黄牛预测结果表
            where to_date(operatetimeforhis) = date_sub('${currenttime}',1)
              and stage like 'fhn%' and flag = '2'
              and risklevel='1'
              and nodetype in ('wound','perm','pert','appenw')) p1
where p1.rn=1 
union 
select p1.registno,p1.itemid,concat_ws('/',collect_set(b.rulename)) as rulename,p1.nodetype,p1.operatetimeforhis from 
           (select itemid --人伤标的
                  ,registno  --报案号
                  ,rulename  --规则名称
                  ,nodetype
                  ,operatetimeforhis
                  ,risklevel
                  ,flag
                  ,row_number() over(partition by itemid order by operatetimeforhis desc) rn --排序字段
             from ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 --反欺诈风险结果规则信息表
            where to_date(operatetimeforhis) = date_sub('${currenttime}',1)
              and (rulename like '%FKS%' or rulename like '%黄牛%')
              and flag = '1'
              and risklevel='H'
              and nodetype in ('wound','perm','pert','appenw')) p1
inner join ${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02 b
        on p1.itemid = b.itemid and p1.operatetimeforhis = b.operatetimeforhis
where p1.rn=1 
and  b.risklevel = 'H' and (b.rulename like '%FKS%' or b.rulename like '%黄牛%') and b.flag = '1'
and b.nodetype in ('wound','perm','pert','appenw')
group by p1.registno,p1.itemid,p1.nodetype,p1.operatetimeforhis
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

# #装配QUERY到SP函数
# Shlog "INFO" "query_1-人伤反黄牛检测规则基本信息"   ${logfile}
# Insert_Overwrite "${query_1}" "${tmp_table_1}"  "${logfile}" "${source_para}"

# Shlog "INFO" "query_2-人伤反嫁接检测规则基本信息"   ${logfile}
# Insert_Append "${query_2}" "${tmp_table_1}" "${logfile}" "${source_para}"

# Shlog "INFO" "query_3-数据插入落地表"   ${logfile}
# Insert_Partition "${query_3}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "query_4-人伤两反新模型基本信息"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${tmp_table_2}" "${source_para}"

# Shlog "INFO" "query_5-老模型-反嫁接 触发规则"   ${logfile}
# Insert_Partition "${query_5}" "${logfile}" "${tmp_table_3}" "${source_para}"

# Shlog "INFO" "query_6-老模型-反嫁接 不触发规则"   ${logfile}
# Insert_Partition "${query_6}" "${logfile}" "${tmp_table_4}" "${source_para}"

# Shlog "INFO" "query_7-老模型-反黄牛 触发规则"   ${logfile}
# Insert_Partition "${query_7}" "${logfile}" "${tmp_table_5}" "${source_para}"

# Shlog "INFO" "query_8-老模型-反黄牛 不触发规则"   ${logfile}
# Insert_Partition "${query_8}" "${logfile}" "${tmp_table_6}" "${source_para}"

Shlog "INFO" "query_9-新模型-反嫁接 触发规则"   ${logfile}
Insert_Partition "${query_9}" "${logfile}" "${tmp_table_7}" "${source_para}"

Shlog "INFO" "query_10-新模型-反嫁接/反黄牛 不触发规则"   ${logfile}
Insert_Partition "${query_10}" "${logfile}" "${tmp_table_8}" "${source_para}"

Shlog "INFO" "query_11-新模型-反黄牛 触发规则"   ${logfile}
Insert_Partition "${query_11}" "${logfile}" "${tmp_table_9}" "${source_para}"

Shlog "INFO" "CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "人伤反黄牛反嫁接检测规则基本信息"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"
Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_02" "${logfile}"
# Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_03" "${logfile}"
# Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_04" "${logfile}"
# Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_05" "${logfile}"
# Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_06" "${logfile}"
Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_07" "${logfile}"
Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_08" "${logfile}"
Refresh_Table "${owner_1}" "${owner_1}.TMP_CLAIM_PERSON_SCALP_REVERSE_CHECK_RULE_BASE_INFO_09" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

