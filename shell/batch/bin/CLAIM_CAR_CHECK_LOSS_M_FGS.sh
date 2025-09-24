#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_CHECK_LOSS_M_FGS.sh
#脚本功能:      智慧理赔效能监控-查勘定损岗指标明细数据-分公司
#编写人  :      hebinfeng
#编写日期:      2020-11-03
#修改记录:
# sh CLAIM_CAR_CHECK_LOSS_M_FGS.sh -s 2020-09-17 -e 2020-09-17 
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



owner_1="ch_zyy_zhlp" 


#############################
# 设计存储临时表("="附近不要留空格)
#############################
#table_source_1=""
table_tmp_1="${owner_1}.tmp_claim_car_check_loss_m_fgs_1"
table_tmp_2="${owner_1}.tmp_claim_car_check_loss_m_fgs_2"
table_tmp_part="${owner_1}.tmp_claim_car_check_loss_m_fgs_part"
table_tmp_send="${owner_1}.tmp_claim_car_check_loss_m_fgs_send"
table="${owner_1}.claim_car_check_loss_m_fgs"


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
v_month_enddate=`get_lastmonth_end $v_end_date` #上月末 2020-09-30
v_month_enddate_load=${v_month_enddate//-/}     #上月末 20200930


#############################
# SQL语句赋值
#############################
#说明query功能

#临时表1 数据处理
query_1="
  select 
     a.comcode2 --二级机构代码
    ,a.reportdate --月份（月末日期）
      ,sum(case when a.usercode like 'adj%' then 0 else 1 end )      as checkloss_persons            --'机构查勘定损岗人数'  
      ,sum(a.onsite_person_regnum)                                    as zhlp_0091 --当年现场人伤查勘案件数量(现场查勘（复勘）人伤)（计算字段）
      ,sum(a.onsite_noperson_regnum)                                  as zhlp_0092 --当年现场非人伤查勘案件数量(现场查勘（复勘）非人伤)（计算字段）
      ,sum(a.isphone_regnum)                                          as zhlp_0093 --电话直赔案件数量(线上查勘)（计算字段）
      ,sum(a.carproploss_tknum0)                                      as zhlp_0094 --当年车物定损数量(0提交)（计算字段）
      ,sum(a.carproploss_tknum1w)                                     as zhlp_0095 --当年车物定损数量((0-1w(不含)（计算字段）
      ,sum(a.carproploss_tknum3w)                                     as zhlp_0096 --当年车物定损数量(1w-3w(不含)（计算字段）
      ,sum(a.carproploss_tknum10w)                                    as zhlp_0097 --当年车物定损数量(3w-10w(不含)（计算字段）
      ,sum(a.carproploss_tknumover10w)                                as zhlp_0098 --当年车物定损数量(>=10w)（计算字段）
  from 
  ( 
    select t1.* 
    from ch_zyy.a_cep_checkloss_examine_lbl t1 
    inner join 
    (
      select usercode,datadate
      from ch_zyy_zhlp.dt_dim_targetdata_load
      where target_code in ('ZHLP_0146','ZHLP_0124','ZHLP_0125','ZHLP_0126')
      group by usercode,datadate
    ) t2 
    on t1.usercode = t2.usercode and  replace(t1.reportdate,'-','') = t2.datadate 
  ) a
  group by comcode2,reportdate
"

#临时表2 数据处理
query_2="
  select  
    t1.comcode2                                                                     --二级机构代码
    ,t2.datadate                                                                     --月份（月末日期）
    ,case when t1.target_code = 'ZHLP_0100' then t1.target_value end as zhlp_0100 --定损偏差率（手动导入）
    ,case when t1.target_code = 'ZHLP_0146' then t1.target_value end as zhlp_0146 --可修复件更换比（查勘定损岗）（手动导入）
    ,case when t1.target_code = 'ZHLP_0124' then t1.target_value end as zhlp_0124 --打假增效减损贡献度（手动导入）
    ,case when t1.target_code = 'ZHLP_0192' then t1.target_value end as zhlp_0192 --A项目-锁死触发率（损失标的口径）（手动导入）
    ,case when t1.target_code = 'ZHLP_0102' then t1.target_value end as zhlp_0102 --万下结案周期（手动导入）
    ,case when t1.target_code = 'ZHLP_0103' then t1.target_value end as zhlp_0103 --催办率（手动导入）
    ,case when t1.target_code = 'ZHLP_0126' then t1.target_value end as zhlp_0126 --客户满意度（手动导入）
    ,case when t1.target_code = 'ZHLP_0125' then t1.target_value end as zhlp_0125 --打假增效金额
  from ch_zyy_zhlp.dt_dim_targetdata_load_fgs t1
  inner join (select max(datadate) datadate from ch_zyy_zhlp.dt_dim_targetdata_load_fgs) t2
    on t1.datadate = t2.datadate
  where t1.target_code in ('ZHLP_0100','ZHLP_0146','ZHLP_0124','ZHLP_0192','ZHLP_0102','ZHLP_0103','ZHLP_0125','ZHLP_0126')
"

# 插入 part 表 
query_3="
select  
      cast( a.reportdate                                    as string)  as reportdate           -- 统计日期（YYYY-MM-dd）                     string
     ,cast( b.company_no                                           as string)  as comcode              -- 所属机构代码                     string 
     ,cast( b.levl_1_cmpn_no                                       as string)  as comcode1             -- 省份城市机构代码                 string
     ,cast( b.levl_2_cmpn_no                                       as string)  as comcode2             -- 二级机构代码                     string
     ,cast( b.levl_3_cmpn_no                                       as string)  as comcode3             -- 三级机构代码                     string
     ,cast( b.levl_4_cmpn_no                                       as string)  as comcode4             -- 四级机构代码                     string
     ,cast( b.levl_5_cmpn_no                                       as string)  as comcode5             -- 五级机构代码                     string
     ,cast( b.levl_6_cmpn_no                                       as string)  as comcode6             -- 六级机构代码                     string 
     ,cast( c.province_code                                        as string)  as province_code        -- 行政区_省代码                    string 
     ,cast( c.city_code                                            as string)  as city_code            -- 行政区_市代码                    string 
     ,cast( c.county_code                                          as string)  as county_code          -- 行政区_区代码                    string 
     ,cast( a.zhlp_0091                                            as double)  as zhlp_0091            -- 现场查勘（复勘）人伤件数         double 
     ,cast( a.zhlp_0092                                            as double)  as zhlp_0092            -- 现场查勘（复勘）非人伤件数       double
     ,cast( a.zhlp_0093                                            as double)  as zhlp_0093            -- 线上查勘件数                     double 
     ,cast( a.zhlp_0094                                            as double)  as zhlp_0094            -- 核损通过金额0提交任务数          double 
     ,cast( a.zhlp_0095                                            as double)  as zhlp_0095            -- 核损通过金额0-1万任务数          double
     ,cast( a.zhlp_0096                                            as double)  as zhlp_0096            -- 核损通过金额1万-3万交任务数      double 
     ,cast( a.zhlp_0097                                            as double)  as zhlp_0097            -- 核损通过金额3万-10万任务数       double 
     ,cast( a.zhlp_0098                                            as double)  as zhlp_0098            -- 核损通过金额10万以上任务数       double 
     ,cast( a.zhlp_0100                                            as double)  as zhlp_0100            -- 定损偏差率                       double
     ,cast( a.zhlp_0146                                            as double)  as zhlp_0146            -- 可修复件更换比（查勘定损岗）     double
     ,cast( a.zhlp_0124                                            as double)  as zhlp_0124            -- 打假增效减损贡献度               double
     ,cast( a.zhlp_0125                                            as double)  as zhlp_0125            -- 打假增效金额                     double 
     ,cast( a.zhlp_0192                                            as double)  as zhlp_0192            -- a项目-锁死触发率（损失标的口径）                   double
     ,cast( a.zhlp_0102                                            as double)  as zhlp_0102            -- 万下结案周期                     double 
     ,cast( a.zhlp_0103                                            as double)  as zhlp_0103            -- 催办率                           double
     ,cast( a.zhlp_0126                                            as double)  as zhlp_0126            -- 客户满意度                       double
     ,cast( 'I'                                                    as string)  as etl_stat_cd          -- 数据状态代码                     string
     ,cast( ''                                                     as string)  as etl_sys_cd           --数据来源系统代码                  string
     ,cast( 'CH_ZYY.A_CEP_CHECKLOSS_EXAMINE_LBL'                   as string)  as etl_job              --源表名                            string
     ,cast( 'CLAIM_L_CAR_CHECK_LOSS_M_FGS.sh'                      as string)  as etl_src              --etl脚本名                         string
     ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm        --记录插入时间                      string
     ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm         --数据更新时间                      string
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from 
(
  select 
    max(t1.reportdate) as reportdate
    ,t2.comcode2
    ,cast( max( t1.zhlp_0091 / t1.checkloss_persons )                     as double)  as zhlp_0091
    ,cast( max( t1.zhlp_0092 / t1.checkloss_persons )                     as double)  as zhlp_0092
    ,cast( max( t1.zhlp_0093 / t1.checkloss_persons )                     as double)  as zhlp_0093
    ,cast( max( t1.zhlp_0094 / t1.checkloss_persons )                     as double)  as zhlp_0094
    ,cast( max( t1.zhlp_0095 / t1.checkloss_persons )                     as double)  as zhlp_0095
    ,cast( max( t1.zhlp_0096 / t1.checkloss_persons )                     as double)  as zhlp_0096
    ,cast( max( t1.zhlp_0097 / t1.checkloss_persons )                     as double)  as zhlp_0097
    ,cast( max( t1.zhlp_0098 / t1.checkloss_persons )                     as double)  as zhlp_0098
    ,cast( max( t2.zhlp_0100                        )                     as double)  as zhlp_0100
    ,cast( max( t2.zhlp_0146                        )                     as double)  as zhlp_0146
    ,cast( max( t2.zhlp_0124                        )                     as double)  as zhlp_0124
    ,cast( max( t2.zhlp_0125                        )                     as double)  as zhlp_0125
    ,cast( max( t2.zhlp_0192                        )                     as double)  as zhlp_0192
    ,cast( max( t2.zhlp_0102                        )                     as double)  as zhlp_0102
    ,cast( max( t2.zhlp_0103                        )                     as double)  as zhlp_0103
    ,cast( max( t2.zhlp_0126                        )                     as double)  as zhlp_0126
  from ${table_tmp_1} t1
  inner join ${table_tmp_2} t2
    on t1.comcode2 = t2.comcode2 and replace(t1.reportdate,'-','') = t2.datadate 
  where t2.comcode2 != '31000000'
  group by t2.comcode2
  union all 
  select 
    max(t1.reportdate) as reportdate
    ,t2.comcode2
    ,cast( max( t1.zhlp_0091 / t1.checkloss_persons                   )   as double)  as zhlp_0091
    ,cast( max( t1.zhlp_0092 / t1.checkloss_persons                   )   as double)  as zhlp_0092
    ,cast( max( t1.zhlp_0093 / t1.checkloss_persons                   )   as double)  as zhlp_0093
    ,cast( max( t1.zhlp_0094 / t1.checkloss_persons                   )   as double)  as zhlp_0094
    ,cast( max( t1.zhlp_0095 / t1.checkloss_persons                   )   as double)  as zhlp_0095
    ,cast( max( t1.zhlp_0096 / t1.checkloss_persons                   )   as double)  as zhlp_0096
    ,cast( max( t1.zhlp_0097 / t1.checkloss_persons                   )   as double)  as zhlp_0097
    ,cast( max( t1.zhlp_0098 / t1.checkloss_persons                   )   as double)  as zhlp_0098
    ,cast( max( t2.zhlp_0100                                          )   as double)  as zhlp_0100
    ,cast( max( t2.zhlp_0146                                          )   as double)  as zhlp_0146
    ,cast( max( t2.zhlp_0124                                          )   as double)  as zhlp_0124
    ,cast( max( t2.zhlp_0125                                          )   as double)  as zhlp_0125
    ,cast( max( t2.zhlp_0192                                          )   as double)  as zhlp_0192
    ,cast( max( t2.zhlp_0102                                          )   as double)  as zhlp_0102
    ,cast( max( t2.zhlp_0103                                          )   as double)  as zhlp_0103
    ,cast( max( t2.zhlp_0126                                          )   as double)  as zhlp_0126
  from 
  ( select 
       reportdate
      ,sum(zhlp_0091)           as zhlp_0091
      ,sum(zhlp_0092)           as zhlp_0092
      ,sum(zhlp_0093)           as zhlp_0093
      ,sum(zhlp_0094)           as zhlp_0094
      ,sum(zhlp_0095)           as zhlp_0095
      ,sum(zhlp_0096)           as zhlp_0096
      ,sum(zhlp_0097)           as zhlp_0097
      ,sum(zhlp_0098)           as zhlp_0098
      ,sum(checkloss_persons)   as checkloss_persons
      ,count(distinct comcode2) as cmocode_sum
    from ${table_tmp_1}
    group by reportdate
  ) t1
  inner join (select * from ${table_tmp_2} where comcode2 = '31000000')t2
    on replace(t1.reportdate,'-','') = t2.datadate 
  group by t2.comcode2
)a 
left join ch_zyy_zhlp.employee_company_structure_bussiness_A b
    on a.comcode2 = b.company_no
left join ch_zyy_zhlp.dt_t_pub_policy_region_cfg c
  on a.comcode2 = c.org_code 

"

# 插入 send 表
query_4="
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
     a.reportdate    
    ,a.comcode       
    ,a.comcode1      
    ,a.comcode2      
    ,a.comcode3      
    ,a.comcode4      
    ,a.comcode5      
    ,a.comcode6      
    ,a.province_code 
    ,a.city_code     
    ,a.county_code   
    ,a.zhlp_0091     
    ,a.zhlp_0092     
    ,a.zhlp_0093     
    ,a.zhlp_0094     
    ,a.zhlp_0095     
    ,a.zhlp_0096     
    ,a.zhlp_0097     
    ,a.zhlp_0098     
    ,a.zhlp_0100     
    ,a.zhlp_0146     
    ,a.zhlp_0124     
    ,a.zhlp_0125     
    ,a.zhlp_0192     
    ,a.zhlp_0102     
    ,a.zhlp_0103     
    ,a.zhlp_0126     
    ,'D' as etl_stat_cd 
    ,a.etl_sys_cd   
    ,a.etl_job       
    ,a.etl_src       
    ,a.etl_inst_dttm 
    ,a.etl_upd_dttm  
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (
  select *, row_number() over(partition by reportdate,comcode order by etl_upd_dttm desc) rn --排序字段
  from ${table} t
  -- reportdate = 月末
  where t.reportdate in ( 
    select max(reportdate) from ${table_tmp_part}
  )
) a
left join ${table_tmp_part} b
  on a.reportdate = b.reportdate and a.comcode = b.comcode
where a.rn = 1 
  and b.reportdate is null
union all
select 
   a.reportdate    
  ,a.comcode       
  ,a.comcode1      
  ,a.comcode2      
  ,a.comcode3      
  ,a.comcode4      
  ,a.comcode5      
  ,a.comcode6      
  ,a.province_code 
  ,a.city_code     
  ,a.county_code   
  ,a.zhlp_0091     
  ,a.zhlp_0092     
  ,a.zhlp_0093     
  ,a.zhlp_0094     
  ,a.zhlp_0095     
  ,a.zhlp_0096     
  ,a.zhlp_0097     
  ,a.zhlp_0098     
  ,a.zhlp_0100     
  ,a.zhlp_0146     
  ,a.zhlp_0124     
  ,a.zhlp_0125     
  ,a.zhlp_0192     
  ,a.zhlp_0102     
  ,a.zhlp_0103     
  ,a.zhlp_0126     
  ,a.etl_stat_cd 
  ,a.etl_sys_cd   
  ,a.etl_job       
  ,a.etl_src       
  ,a.etl_inst_dttm 
  ,a.etl_upd_dttm
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_part} a
;


"

# 插入分区宽表
query_5="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
   a.reportdate    
  ,a.comcode       
  ,a.comcode1      
  ,a.comcode2      
  ,a.comcode3      
  ,a.comcode4      
  ,a.comcode5      
  ,a.comcode6      
  ,a.province_code 
  ,a.city_code     
  ,a.county_code   
  ,a.zhlp_0091     
  ,a.zhlp_0092     
  ,a.zhlp_0093     
  ,a.zhlp_0094     
  ,a.zhlp_0095     
  ,a.zhlp_0096     
  ,a.zhlp_0097     
  ,a.zhlp_0098     
  ,a.zhlp_0100     
  ,a.zhlp_0146     
  ,a.zhlp_0124     
  ,a.zhlp_0125     
  ,a.zhlp_0192     
  ,a.zhlp_0102     
  ,a.zhlp_0103     
  ,a.zhlp_0126     
  ,a.etl_stat_cd 
  ,a.etl_sys_cd   
  ,a.etl_job       
  ,a.etl_src       
  ,a.etl_inst_dttm 
  ,a.etl_upd_dttm
  ,a.rowlock
from ${table_tmp_part} a
;

"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_1-智慧理赔效能监控-查勘定损岗指标临时数据-1-分公司 "   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-智慧理赔效能监控-查勘定损岗指标临时数据-2-分公司 "   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"


#############
##生成最终结果表
#############
Shlog "INFO" "query_3-智慧理赔效能监控-查勘定损岗指标明细数据-分公司 融合到 part 表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-智慧理赔效能监控-查勘定损岗指标明细数据-分公司 融合到 send 表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_5-智慧理赔效能监控-查勘定损岗指标明细数据-分公司 融合到分区表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_CAR_CHECK_LOSS_M_FGS" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_CAR_CHECK_LOSS_M_FGS.sh"   ${logfile}
Shlog "INFO" "智慧理赔效能监控-查勘定损岗指标明细-分公司数据"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

