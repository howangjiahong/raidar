#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_VERIFY_LOSS_M.sh
#脚本功能:      智慧理赔效能监控-核价核损岗明指标明细表
#编写人  :      hebinfeng
#编写日期:      2020-09-16
#修改记录:
# sh CLAIM_CAR_VERIFY_LOSS_M.sh -s 2020-09-17 -e 2020-09-17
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



owner_1=${CH_ZYY_ZHLP}


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_zyy_1="${owner_1}.tmp_claim_car_verify_loss_m_1"
table_zyy_2="${owner_1}.tmp_claim_car_verify_loss_m_2"
table_zyy_3="${owner_1}.tmp_claim_car_verify_loss_m_3"
table_zyy_4="${owner_1}.tmp_claim_car_verify_loss_m_4"
table_zyy_send="${owner_1}.tmp_claim_car_verify_loss_m_send"
table_zyy_part="${owner_1}.tmp_claim_car_verify_loss_m_part"
table="${owner_1}.claim_car_verify_loss_m"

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

## 使用 传入的 -s 参数 取上月末日期
v_month_enddate=`get_lastmonth_end $v_end_date` #上月末   2020-09-30
v_month_enddate_last=`get_lastmonth_end $v_month_enddate` #2020-08-31
v_month_enddate_last_last=`get_lastmonth_end $v_month_enddate_last` #2020-07-31
v_month_enddate_load=${v_month_enddate//-/}     #上月末   20200930
v_month_date=${v_month_enddate:0:7}              #上月    2020-09




#############################
# SQL语句赋值
#############################
#说明query功能
#核价核损岗明指标明细数据临时表    根据 人员姓名 分组求和
#query_1="
#select
#     a.reportdate                                                                                                                                               as reportdate                        --'统计日期' 
#    ,case when concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) = '-' then '无' else concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) end     as username                      --'员工姓名'  
#    ,sum(case when sumverifylossseg <> '0' and sumlossapprovaltype = '车辆' then verifylosscnt_y else 0 end)                                                    as verifylosscnt_car_y           --'当年核价核损标准工作量'
#    ,sum(case when sumverifylossseg <> '0' and sumlossapprovaltype = '车辆' then verifylosscnt_m else 0 end)                                                    as verifylosscnt_car_m               --'车辆核价核损标准工作量当月(车辆定损任务数)' 
#    ,sum((case when sumverifylossseg in ('0-3k', '3k-1w') then verifylosscnt_m else 0 end)/(1/1) 
#       + (case when sumverifylossseg in ('1-2w', '2-3w') then verifylosscnt_m else 0 end)/(1/2) 
#       + (case when sumverifylossseg in ('3-5w', '5-10w') then verifylosscnt_m else 0 end)/ (1/4) 
#       + (case when sumverifylossseg in ('10-20w', '20-30w', '30-50w', '50w以上') then verifylosscnt_m else 0 end)/(1/6))     as verifylosscnt_m --月核价核损标准工作量
#    ,sum(case when isautoverify = '否' then sumlossapproval_max_y else 0 end)                                                     as sumlossapproval_max_y         --'最高定损金额' 
#    ,sum(case when sumverifylossseg <> '0' then verifylossamt_y else 0 end)                                                       as verifylossamt_y               --'核损核价通过金额' 
#    ,sum(case when isrpairamountflag = '是' and isautoverify = '否' then verifylossamt_y-repairapprovalamt_y else 0 end)          as repairapprovalamt_y           --'验车减损'  
#    ,sum(case when isautoverify = '否' then sumlossapproval_rescue_max_y else 0 end)                                              as sumlossapproval_rescue_max_y  --'最大定损施救费' 
#    ,sum(case when isautoverify = '否' then verifylossamt_rescue_y else 0 end)                                                    as verifylossamt_rescue_y        --'施救减损' 
#    ,sum(case when sumverifylossseg <> '0' then changecnt_y else 0 end)                                                           as changecnt_y                   --'核损通过的换件数量'  
#    ,sum(verifylossamt_y)                                                                                                         as verifylossamt_y_3k            --'个人核损通过金额' 
#    ,sum(verifylosscnt_y)                                                                                                         as sumlossapprovalcnt_loss_y     --'个人定损件数' 
#    ,sum(verifylossamt_y)                                                                                                         as verifylossamt_com_y_3k        --'分公司核损通过金额'  
#    ,sum(verifylosscnt_y)                                                                                                         as verifylossamt_com_y           --'分公司定损件数' 
#from  ccic_edw.da_clm_postexam_verify a
#where a.reportdate < '2021-05-18'
#group by a.reportdate
#    ,case when concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) = '-' then '无' else concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) end
#"

query_1="
with table_a as 
(select
    reportdate
    ,case when nvl(b.comcode2,'')='' then '无' else b.comcode2 end as comcode2
    ,case when nvl(b.std_comname2,'')='' then '无' else b.std_comname2 end as comname2
    ,case when concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) = '-' then '无' else concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) end as username
    ,case when nvl(a.sumverifylossseg,'')='' then '无' else a.sumverifylossseg end as sumverifylossseg
    ,sum(case when sumverifylossseg in ('0-3k', '3k-1w') then verifylosscnt_m else 0 end)                                 as verifylosscnt_m_1w
    ,sum(case when sumverifylossseg in ('1-2w', '2-3w') then verifylosscnt_m else 0 end)                                  as verifylosscnt_m_3w
    ,sum(case when sumverifylossseg in ('3-5w', '5-10w') then verifylosscnt_m else 0 end)                                 as verifylosscnt_m_10w
    ,sum(case when sumverifylossseg in ('10-20w', '20-30w', '30-50w', '50w以上') then verifylosscnt_m else 0 end)         as verifylosscnt_m_10wm
    ,sum(case when sumverifylossseg <> '0' then verifylossamt_y else 0 end)                                               as verifylossamt_y
    ,sum(case when isautoverify = '否' then sumlossapproval_max_y else 0 end)                                             as sumlossapproval_max_y
    ,sum(case when isrpairamountflag = '是' and isautoverify = '否' then verifylossamt_y-repairapprovalamt_y else 0 end)  as repairapprovalamt_y
    ,sum(case when isautoverify = '否' then sumlossapproval_rescue_max_y else 0 end)                                      as sumlossapproval_rescue_max_y
    ,sum(case when isautoverify = '否' then verifylossamt_rescue_y else 0 end)                                            as verifylossamt_rescue_y
    ,sum(case when sumverifylossseg <> '0' then changecnt_y else 0 end)                                                   as changecnt_y
    ,sum(verifylossamt_y)                                                                                                 as verifylossamt_y_3k
    ,sum(verifylosscnt_y)                                                                                                 as sumlossapprovalcnt_loss_y
    ,sum(case when sumverifylossseg <> '0' and sumlossapprovaltype = '车辆' then verifylosscnt_m else 0 end)              as verifylosscnt_car_m
    ,sum(case when sumverifylossseg <> '0' and sumlossapprovaltype = '车辆' then verifylosscnt_y else 0 end)              as verifylosscnt_car_y
from ccic_edw.da_clm_postexam_verify a
left join ccic_fdw.edw_prm_company_organ b
on a.usercomcode = b.comcode
where reportdate in ('${v_month_enddate}','${v_month_enddate_last}','${v_month_enddate_last_last}')
group by reportdate,case when nvl(b.comcode2,'')='' then '无' else b.comcode2 end
    ,case when nvl(b.std_comname2,'')='' then '无' else b.std_comname2 end
    ,case when nvl(a.sumverifylossseg,'')='' then '无' else a.sumverifylossseg end
    ,case when concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) = '-' then '无' else concat(nvl(a.verifyercode,''),'-',nvl(a.verifyername,'')) end
),
table_b as 
(select
    reportdate
    ,case when nvl(b.comcode2,'')='' then '无' else b.comcode2 end as comcode2
    ,case when nvl(b.std_comname2,'')='' then '无' else b.std_comname2 end as comname2
    ,case when nvl(a.sumverifylossseg,'')='' then '无' else a.sumverifylossseg end as sumverifylossseg
    ,sum(verifylossamt_y) as verifylossamt_com_y_3k
    ,sum(verifylosscnt_y) as verifylossamt_com_y 
from ccic_edw.da_clm_postexam_verify a
left join ccic_fdw.edw_prm_company_organ b
on a.comcode = b.comcode
where reportdate in ('${v_month_enddate}','${v_month_enddate_last}','${v_month_enddate_last_last}')
group by reportdate,case when nvl(b.comcode2,'')='' then '无' else b.comcode2 end
    ,case when nvl(b.std_comname2,'')='' then '无' else b.std_comname2 end
    ,case when nvl(a.sumverifylossseg,'')='' then '无' else a.sumverifylossseg end
),
table_finally
as 
(select a.username 
      ,a.reportdate
      ,a.sumverifylossseg
      ,a.verifylosscnt_m_1w
      ,a.verifylosscnt_m_3w
      ,a.verifylosscnt_m_10w
      ,a.verifylosscnt_m_10wm
      ,a.verifylossamt_y
      ,a.sumlossapproval_max_y
      ,a.repairapprovalamt_y
      ,a.sumlossapproval_rescue_max_y
      ,a.verifylossamt_rescue_y
      ,a.changecnt_y
      ,a.verifylossamt_y_3k
      ,a.sumlossapprovalcnt_loss_y
      ,a.verifylosscnt_car_m
      ,a.verifylosscnt_car_y
      ,b.verifylossamt_com_y_3k
      ,b.verifylossamt_com_y
from table_a a
left join table_b b
on a.comcode2 = b.comcode2
and a.comname2 = b.comname2
and a.sumverifylossseg = b.sumverifylossseg
and a.reportdate  = b.reportdate
)
select
     a.reportdate                  as reportdate                        --'统计日期' 
    ,a.username                          as username                      --'员工姓名'  
    ,sum(a.verifylosscnt_car_y)          as verifylosscnt_car_y           --'当年核价核损标准工作量'
    ,sum(a.verifylosscnt_car_m)          as verifylosscnt_car_m               --'车辆核价核损标准工作量当月(车辆定损任务数)' 
    ,sum(verifylosscnt_m_1w/(1/1) 
       + verifylosscnt_m_3w/(1/2) 
       + verifylosscnt_m_10w/ (1/4) 
       + verifylosscnt_m_10wm/(1/6))     as verifylosscnt_m --月核价核损标准工作量    
    ,sum(a.sumlossapproval_max_y)        as sumlossapproval_max_y         --'最高定损金额' 
    ,sum(a.verifylossamt_y)              as verifylossamt_y               --'核损核价通过金额' 
    ,sum(a.repairapprovalamt_y)          as repairapprovalamt_y           --'验车减损'  
    ,sum(a.sumlossapproval_rescue_max_y) as sumlossapproval_rescue_max_y  --'最大定损施救费' 
    ,sum(a.verifylossamt_rescue_y)       as verifylossamt_rescue_y        --'施救减损' 
    ,sum(a.changecnt_y)                  as changecnt_y                   --'核损通过的换件数量'  
    ,sum(a.verifylossamt_y_3k)           as verifylossamt_y_3k            --'个人核损通过金额' 
    ,sum(a.sumlossapprovalcnt_loss_y)    as sumlossapprovalcnt_loss_y     --'个人定损件数' 
    ,sum(a.verifylossamt_com_y_3k)       as verifylossamt_com_y_3k        --'分公司核损通过金额'  
    ,sum(a.verifylossamt_com_y)          as verifylossamt_com_y           --'分公司定损件数' 
from  table_finally a
group by a.username,a.reportdate
"


#手工导入岗位指标值   可修复件更换率
query_2="
select 
    cast( a.usercode as string) as usercode 
    ,max(b.datadate) datadate
    ,cast( sum((case when a.target_code='ZHLP_0065' then a.target_value else 0 end)) as double) as ZHLP_0065  --可修复件更换率
    ,cast( sum((case when a.target_code='ZHLP_0112' then a.target_value else 0 end)) as double) as ZHLP_0112  --核减率
    ,cast( sum((case when a.target_code='ZHLP_0121' then a.target_value else 0 end)) as double) as ZHLP_0121  --核损件均变化率
    ,cast( sum((case when a.target_code='ZHLP_0206' then a.target_value else 0 end)) as double) as ZHLP_0206  --K项目-触发率（手工导入）

from ${owner_1}.dt_dim_targetdata_load a
inner join (select max(datadate) datadate from ${owner_1}.dt_dim_targetdata_load) b 
on a.datadate = b.datadate
where target_code in ('ZHLP_0065','ZHLP_0112','ZHLP_0121','ZHLP_0206')
group by usercode
"

# 核价核损岗明指标明细数据临时表   求和的结果进行数值计算
query_3="
select
     cast( a.reportdate                                             as string)    as reportdate                       --'统计日期' 
    ,cast( split(a.username,'-')[1]                                  as string)    as username                         --'员工姓名'  
    ,cast( substr(a.reportdate,1,7)                                      as string)   as last_month                       --'上月日期' 
    ,cast( split(a.username,'-')[0]                                  as string)    as usercode                         --'员工代码' 
    ,cast( a.verifylosscnt_car_y                                     as double)    as verifylosscnt_car_y              --'当年核价核损标准工作量'
    ,cast( a.verifylosscnt_m / 22                                    as double)    as zhlp_0105                        --'核价核损日标准工作量' 
    ,cast( a.sumlossapproval_max_y                                   as double)    as sumlossapproval_max_y            --'最高定损金额' 
    ,cast( a.verifylossamt_y                                         as double)    as verifylossamt_y                  --'核损核价通过金额' 
    ,cast( a.repairapprovalamt_y                                     as double)    as repairapprovalamt_y              --'验车减损'  
    ,cast( a.sumlossapproval_rescue_max_y                            as double)    as sumlossapproval_rescue_max_y     --'最大定损施救费' 
    ,cast( a.verifylossamt_rescue_y                                  as double)    as verifylossamt_rescue_y           --'施救减损' 
    ,cast( a.sumlossapproval_rescue_max_y - a.verifylossamt_rescue_y as double)    as rescue_y                         --'核损核价通过施救费'  
    ,cast( b.ZHLP_0112                                               as double)    as zhlp_0112                        --'核减率'
    ,cast( a.changecnt_y                                             as double)    as changecnt_y                      --'核损通过的换件数量'  
    ,cast( a.changecnt_y / a.verifylosscnt_car_y                     as double)    as zhlp_0114                        --'车均换件量'  
    ,cast( a.verifylossamt_y_3k                                      as double)    as verifylossamt_y_3k               --'个人核损通过金额' 
    ,cast( a.sumlossapprovalcnt_loss_y                               as double)    as sumlossapprovalcnt_loss_y        --'个人定损件数' 
    ,cast( a.verifylossamt_y_3k / a.sumlossapprovalcnt_loss_y        as double)    as verifylossamt_y_3k_avg           --'核损人员权限内件均'  
    ,cast( a.verifylossamt_com_y_3k                                  as double)    as verifylossamt_com_y_3k           --'分公司核损通过金额'  
    ,cast( a.verifylossamt_com_y                                     as double)    as verifylossamt_com_y              --'分公司定损件数' 
    ,cast( a.verifylossamt_com_y_3k / a.verifylossamt_com_y          as double)    as verifylossamt_com_y_3k_avg       --'分公司同金额段件均件均' 
    ,cast( b.ZHLP_0121                                               as double)    as zhlp_0121                        --'核损件均变化率'
    ,cast( b.ZHLP_0206                                               as double)    as zhlp_0206                         --'K项目-触发率（手工导入）'  
    ,cast( b.ZHLP_0065                                               as double)    as ZHLP_0065                         --'可修复件更换率'  
from  ${table_zyy_1}  a
inner join  ${table_zyy_4} b
    on split(a.username,'-')[0] = b.usercode 
where replace(a.reportdate,'-','')  in (
    select max(datadate) 
    from ${table_zyy_4}
)
"

# 核损件均变化率 中位值 
query_4="
select max(t.target_value) verifylossamt_mid_rate
from ${owner_1}.dt_dim_targetdata_load_fgs t
where t.datadate in (
    select max(datadate) datadate
    from ${table_zyy_4}
)
and t.target_code='verifylossamt_mid_rate' 
"


# 插入part表
query_5="
select
     cast( a.reportdate                                           as string)  as reportdate                     --统计日期
    ,cast( a.username                                             as string)  as username                     --人员姓名               
    ,cast( a.last_month                                           as string)  as last_month                   --上月日期               
    ,cast( a.usercode                                             as string)  as usercode                     --员工代码               
    ,cast( d.comcode                                              as string)  as comcode                      --所属机构代码           
    ,cast( e.levl_1_cmpn_no                                       as string)  as comcode1                     --省份城市机构代码       
    ,cast( e.levl_2_cmpn_no                                       as string)  as comcode2                     --二级机构代码           
    ,cast( e.levl_3_cmpn_no                                       as string)  as comcode3                     --三级机构代码           
    ,cast( e.levl_4_cmpn_no                                       as string)  as comcode4                     --四级机构代码           
    ,cast( e.levl_5_cmpn_no                                       as string)  as comcode5                     --五级机构代码           
    ,cast( e.levl_6_cmpn_no                                       as string)  as comcode6                     --六级机构代码           
    ,cast( f.province_code                                        as string)  as province_code                --行政区_省代码          
    ,cast( f.city_code                                            as string)  as city_code                    --行政区_市代码          
    ,cast( f.county_code                                          as string)  as county_code                  --行政区_区代码          
    ,cast( a.verifylosscnt_car_y                                  as double)  as verifylosscnt_car_y          --当年核价核损标准工作量 
    ,cast( a.zhlp_0105                                            as double)  as zhlp_0105                    --核价核损月标准工作量   
    ,cast( a.sumlossapproval_max_y                                as double)  as sumlossapproval_max_y        --最高定损金额           
    ,cast( a.verifylossamt_y                                      as double)  as verifylossamt_y              --核损核价通过金额       
    ,cast( a.repairapprovalamt_y                                  as double)  as repairapprovalamt_y          --验车减损               
    ,cast( a.sumlossapproval_rescue_max_y                         as double)  as sumlossapproval_rescue_max_y --最大定损施救费         
    ,cast( a.verifylossamt_rescue_y                               as double)  as verifylossamt_rescue_y       --施救减损               
    ,cast( a.rescue_y                                             as double)  as rescue_y                     --核损核价通过施救费     
    ,cast( a.zhlp_0112                                            as double)  as zhlp_0112                    --核减率                 
    ,cast( a.changecnt_y                                          as double)  as changecnt_y                  --核损通过的换件数量     
    ,cast( a.zhlp_0114                                            as double)  as zhlp_0114                    --车均换件量             
    ,cast( a.zhlp_0065                                            as double)  as zhlp_0065                    --可修复配件更换率       
    ,cast( a.verifylossamt_y_3k                                   as double)  as verifylossamt_y_3k           --个人核损通过金额       
    ,cast( a.sumlossapprovalcnt_loss_y                            as double)  as sumlossapprovalcnt_loss_y    --个人定损件数           
    ,cast( a.verifylossamt_y_3k_avg                               as double)  as verifylossamt_y_3k_avg       --核损人员权限内件均     
    ,cast( a.verifylossamt_com_y_3k                               as double)  as verifylossamt_com_y_3k       --分公司核损通过金额     
    ,cast( a.verifylossamt_com_y                                  as double)  as verifylossamt_com_y          --分公司定损件数         
    ,cast( a.verifylossamt_com_y_3k_avg                           as double)  as verifylossamt_com_y_3k_avg   --分公司同金额段件均件均 
    ,cast( a.zhlp_0121                                            as double)  as zhlp_0121                    --核损件均变化率         
    ,cast( b.verifylossamt_mid_rate                               as double)  as verifylossamt_mid_rate       --核损件均变化率中位值   
    ,cast( a.zhlp_0206                                            as double)  as zhlp_0206                    --触发率                 
    ,cast( 'I'                                                    as string)  as etl_stat_cd                  --数据状态代码           
    ,cast( ''                                                     as string)  as etl_sys_cd                   --数据来源系统代码       
    ,cast( 'CLAIM_CAR_VERIFY_LOSS_M.sh'                           as string)  as etl_job                      --Etl脚本名              
    ,cast( 'CCIC_EDW.DM_CARLOSS_VERIFY'                           as string)  as etl_src                      --源表名                 
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm                --记录插入时间           
    ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm                 --数据更新时间
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_zyy_2} a
left join ${table_zyy_3} b
on 1=1

left join ch_zjc.clmbusi_prpduser  d
on a.usercode = d.usercode

left join ${owner_1}.employee_company_structure_bussiness_A e
    on d.comcode = e.company_no 
left join ${owner_1}.dt_t_pub_policy_region_cfg f
on d.comcode = f.org_code 

"

# 插入 send 表
query_6="
alter table ${table_zyy_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_zyy_send} partition(part_zone='${part_zone}') 
select 
  a.reportdate                    --统计日期
  ,a.username                     --人员姓名                string
  ,a.last_month                   --上月日期                string
  ,a.usercode                     --员工代码                string 
  ,a.comcode                      --所属机构代码            string
  ,a.comcode1                     --省份城市机构代码        string
  ,a.comcode2                     --二级机构代码            string
  ,a.comcode3                     --三级机构代码            string
  ,a.comcode4                     --四级机构代码            string
  ,a.comcode5                     --五级机构代码            string
  ,a.comcode6                     --六级机构代码            string
  ,a.province_code                --行政区_省代码           string
  ,a.city_code                    --行政区_市代码           string
  ,a.county_code                  --行政区_区代码           string
  ,a.verifylosscnt_car_y          --当年核价核损标准工作量  double 
  ,a.zhlp_0105                    --核价核损月标准工作量    double 
  ,a.sumlossapproval_max_y        --最高定损金额            double 
  ,a.verifylossamt_y              --核损核价通过金额        double
  ,a.repairapprovalamt_y          --验车减损                double
  ,a.sumlossapproval_rescue_max_y --最大定损施救费          double
  ,a.verifylossamt_rescue_y       --施救减损                double
  ,a.rescue_y                     --核损核价通过施救费      double
  ,a.zhlp_0112                    --核减率                  double
  ,a.changecnt_y                  --核损通过的换件数量      double
  ,a.zhlp_0114                    --车均换件量              double 
  ,a.zhlp_0065                    --可修复配件更换率        double
  ,a.verifylossamt_y_3k           --个人核损通过金额        double
  ,a.sumlossapprovalcnt_loss_y    --个人定损件数            double 
  ,a.verifylossamt_y_3k_avg       --核损人员权限内件均      double
  ,a.verifylossamt_com_y_3k       --分公司核损通过金额      double
  ,a.verifylossamt_com_y          --分公司定损件数          double
  ,a.verifylossamt_com_y_3k_avg   --分公司同金额段件均件均  double 
  ,a.zhlp_0121                    --核损件均变化率          double
  ,a.verifylossamt_mid_rate       --核损件均变化率中位值    double 
  ,a.zhlp_0206                    --触发率                  double
  ,'D' as etl_stat_cd                  --数据状态代码            string
  ,a.etl_sys_cd                   --数据来源系统代码        string
  ,a.etl_job                      --Etl脚本名               string
  ,a.etl_src                      --源表名                  string
  ,a.etl_inst_dttm                --记录插入时间            string
  ,a.etl_upd_dttm                 --数据更新时间            string
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (
  select *, row_number() over(partition by reportdate,usercode order by etl_upd_dttm desc) rn --排序字段
  from ${table} t
  -- reportdate = 月末
  where t.reportdate in ( 
    select max(reportdate) from ${table_zyy_part} 
  )
) a
left join ${table_zyy_part}  b
  on a.reportdate = b.reportdate and a.usercode = b.usercode
where a.rn = 1 
  and b.reportdate is null
union all
select 
  a.reportdate                     --统计日期
  ,a.username                     --人员姓名                string
  ,a.last_month                   --上月日期                string
  ,a.usercode                     --员工代码                string 
  ,a.comcode                      --所属机构代码            string
  ,a.comcode1                     --省份城市机构代码        string
  ,a.comcode2                     --二级机构代码            string
  ,a.comcode3                     --三级机构代码            string
  ,a.comcode4                     --四级机构代码            string
  ,a.comcode5                     --五级机构代码            string
  ,a.comcode6                     --六级机构代码            string
  ,a.province_code                --行政区_省代码           string
  ,a.city_code                    --行政区_市代码           string
  ,a.county_code                  --行政区_区代码           string
  ,a.verifylosscnt_car_y          --当年核价核损标准工作量  double 
  ,a.zhlp_0105                    --核价核损月标准工作量    double 
  ,a.sumlossapproval_max_y        --最高定损金额            double 
  ,a.verifylossamt_y              --核损核价通过金额        double
  ,a.repairapprovalamt_y          --验车减损                double
  ,a.sumlossapproval_rescue_max_y --最大定损施救费          double
  ,a.verifylossamt_rescue_y       --施救减损                double
  ,a.rescue_y                     --核损核价通过施救费      double
  ,a.zhlp_0112                    --核减率                  double
  ,a.changecnt_y                  --核损通过的换件数量      double
  ,a.zhlp_0114                    --车均换件量              double 
  ,a.zhlp_0065                    --可修复配件更换率        double
  ,a.verifylossamt_y_3k           --个人核损通过金额        double
  ,a.sumlossapprovalcnt_loss_y    --个人定损件数            double 
  ,a.verifylossamt_y_3k_avg       --核损人员权限内件均      double
  ,a.verifylossamt_com_y_3k       --分公司核损通过金额      double
  ,a.verifylossamt_com_y          --分公司定损件数          double
  ,a.verifylossamt_com_y_3k_avg   --分公司同金额段件均件均  double 
  ,a.zhlp_0121                    --核损件均变化率          double
  ,a.verifylossamt_mid_rate       --核损件均变化率中位值    double 
  ,a.zhlp_0206                    --触发率                  double
  ,a.etl_stat_cd                  --数据状态代码            string
  ,a.etl_sys_cd                   --数据来源系统代码        string
  ,a.etl_job                      --Etl脚本名               string
  ,a.etl_src                      --源表名                  string
  ,a.etl_inst_dttm                --记录插入时间            string
  ,a.etl_upd_dttm                 --数据更新时间            string
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_zyy_part}  a
;

"



# 插入分区宽表
query_7="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
  a.reportdate                     --统计日期
  ,a.username                     --人员姓名                string
  ,a.last_month                   --上月日期                string
  ,a.usercode                     --员工代码                string 
  ,a.comcode                      --所属机构代码            string
  ,a.comcode1                     --省份城市机构代码        string
  ,a.comcode2                     --二级机构代码            string
  ,a.comcode3                     --三级机构代码            string
  ,a.comcode4                     --四级机构代码            string
  ,a.comcode5                     --五级机构代码            string
  ,a.comcode6                     --六级机构代码            string
  ,a.province_code                --行政区_省代码           string
  ,a.city_code                    --行政区_市代码           string
  ,a.county_code                  --行政区_区代码           string
  ,a.verifylosscnt_car_y          --当年核价核损标准工作量  double 
  ,a.zhlp_0105                    --核价核损月标准工作量    double 
  ,a.sumlossapproval_max_y        --最高定损金额            double 
  ,a.verifylossamt_y              --核损核价通过金额        double
  ,a.repairapprovalamt_y          --验车减损                double
  ,a.sumlossapproval_rescue_max_y --最大定损施救费          double
  ,a.verifylossamt_rescue_y       --施救减损                double
  ,a.rescue_y                     --核损核价通过施救费      double
  ,a.zhlp_0112                    --核减率                  double
  ,a.changecnt_y                  --核损通过的换件数量      double
  ,a.zhlp_0114                    --车均换件量              double 
  ,a.zhlp_0065                    --可修复配件更换率        double
  ,a.verifylossamt_y_3k           --个人核损通过金额        double
  ,a.sumlossapprovalcnt_loss_y    --个人定损件数            double 
  ,a.verifylossamt_y_3k_avg       --核损人员权限内件均      double
  ,a.verifylossamt_com_y_3k       --分公司核损通过金额      double
  ,a.verifylossamt_com_y          --分公司定损件数          double
  ,a.verifylossamt_com_y_3k_avg   --分公司同金额段件均件均  double 
  ,a.zhlp_0121                    --核损件均变化率          double
  ,a.verifylossamt_mid_rate       --核损件均变化率中位值    double 
  ,a.zhlp_0206                    --触发率                  double
  ,a.etl_stat_cd                  --数据状态代码            string
  ,a.etl_sys_cd                   --数据来源系统代码        string
  ,a.etl_job                      --Etl脚本名               string
  ,a.etl_src                      --源表名                  string
  ,a.etl_inst_dttm                --记录插入时间            string
  ,a.etl_upd_dttm                 --数据更新时间            string             
  ,a.rowlock
from ${table_zyy_part}  a
;
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-核价核损岗明指标明细数据临时表    根据 人员姓名 分组求和"   ${logfile}
Insert_Overwrite "${query_1}" "${table_zyy_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-手工导入岗位指标值   可修复件更换率"   ${logfile}
Insert_Overwrite "${query_2}" "${table_zyy_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-核价核损岗明指标明细数据临时表   求和的结果进行数值计算"   ${logfile}
Insert_Overwrite "${query_3}" "${table_zyy_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-核损件均变化率 中位值 "   ${logfile}
Insert_Overwrite "${query_4}" "${table_zyy_3}" "${logfile}" "${source_para}"


Shlog "INFO" "query_5-智慧理赔效能监控-核价核损岗明指标明细数据 融合到 part 表"   ${logfile}
Insert_Overwrite "${query_5}" "${table_zyy_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-智慧理赔效能监控-核价核损岗明指标明细数据 融合到 send 表"   ${logfile}
Insert_Partition "${query_6}" "${logfile}" "${table_zyy_send}" "${source_para}"

Shlog "INFO" "query_7-智慧理赔效能监控-核价核损岗明指标明细数据 融合到分区表"   ${logfile}
Insert_Partition "${query_7}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
#Send_Json_Rowlock "CLAIM_CAR_VERIFY_LOSS_M" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_CAR_VERIFY_LOSS_M.sh"   ${logfile}
Shlog "INFO" "智慧理赔效能监控-核价核损岗明指标明细表"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


