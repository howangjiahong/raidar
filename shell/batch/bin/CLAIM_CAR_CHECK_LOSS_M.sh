#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_CHECK_LOSS_M.sh
#脚本功能:      智慧理赔效能监控-查勘定损岗指标明细数据
#编写人  :      hebinfeng
#编写日期:      2020-09-16
#修改记录:
# sh CLAIM_CAR_CHECK_LOSS_M.sh -s 2020-09-17 -e 2020-09-17 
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
table_tmp_1="${owner_1}.tmp_claim_car_check_loss_1"
table_tmp_part="${owner_1}.tmp_claim_car_check_loss_m_part"
table_tmp_send="${owner_1}.tmp_claim_car_check_loss_m_send"
table="${owner_1}.claim_car_check_loss_m"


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

# 创建临时表
query_0="
create table if not exists ${table_tmp_1}
(
     usercode                    string comment '理赔人员工号' 
    ,datadate                    string 
    ,parts_change_rate           double comment '可修复件更换比（查勘定损岗）'
    ,anti_devote                 double comment '打假增效减损贡献度'
    ,anti_amount                 double comment '打假增效金额'
    ,customer_pleased            double comment '客户满意度'
)
stored as parquet
;

"

#  可修复件更换比（查勘定损岗），打假增效减损贡献度，打假增效金额，客户满意度
query_1="
select 
     a.usercode
     ,max(b.datadate) as  datadate
     ,cast( sum((case when a.target_code='ZHLP_0146' then a.target_value else 0 end)) as double) as parts_change_rate --可修复件更换比（查勘定损岗）
     ,cast( sum((case when a.target_code='ZHLP_0124' then a.target_value else 0 end)) as double) as anti_devote       --打假增效减损贡献度
     ,cast( sum((case when a.target_code='ZHLP_0125' then a.target_value else 0 end)) as double) as anti_amount       --打假增效金额
     ,cast( sum((case when a.target_code='ZHLP_0126' then a.target_value else 0 end)) as double) as  customer_pleased --客户满意度 
from ch_zyy_zhlp.dt_dim_targetdata_load a
inner join (select max(datadate) datadate from ch_zyy_zhlp.dt_dim_targetdata_load) b 
on a.datadate = b.datadate
where target_code in ('ZHLP_0146','ZHLP_0124','ZHLP_0125','ZHLP_0126')
group by usercode
"

#插入 part_tmp表
query_2="
select  
      cast( a.reportdate                                           as string)  as reportdate           -- 统计日期（YYYY-MM-dd）                     string
     ,cast( a.username                                             as string)  as username             -- 理赔人员姓名                     string
     ,cast( a.usercode                                             as string)  as usercode             -- 理赔人员工号                     string
     ,cast( c.comcode                                              as string)  as comcode              -- 所属机构代码                     string 
     ,cast( d.levl_1_cmpn_no                                       as string)  as comcode1             -- 省份城市机构代码                 string
     ,cast( d.levl_2_cmpn_no                                       as string)  as comcode2             -- 二级机构代码                     string
     ,cast( d.levl_3_cmpn_no                                       as string)  as comcode3             -- 三级机构代码                     string
     ,cast( d.levl_4_cmpn_no                                       as string)  as comcode4             -- 四级机构代码                     string
     ,cast( d.levl_5_cmpn_no                                       as string)  as comcode5             -- 五级机构代码                     string
     ,cast( d.levl_6_cmpn_no                                       as string)  as comcode6             -- 六级机构代码                     string 
     ,cast( e.province_code                                        as string)  as province_code        -- 行政区_省代码                    string 
     ,cast( e.city_code                                            as string)  as city_code            -- 行政区_市代码                    string 
     ,cast( e.county_code                                          as string)  as county_code          -- 行政区_区代码                    string 
     ,cast( a.onsite_person_regnum                                 as double)  as zhlp_0091            -- 现场查勘（复勘）人伤件数         double 
     ,cast( a.onsite_noperson_regnum                               as double)  as zhlp_0092            -- 现场查勘（复勘）非人伤件数       double
     ,cast( a.isphone_regnum                                       as double)  as zhlp_0093            -- 线上查勘件数                     double 
     ,cast( a.carproploss_tknum0                                   as double)  as zhlp_0094            -- 核损通过金额0提交任务数          double 
     ,cast( a.carproploss_tknum1w                                  as double)  as zhlp_0095            -- 核损通过金额0-1万任务数          double
     ,cast( a.carproploss_tknum3w                                  as double)  as zhlp_0096            -- 核损通过金额1万-3万交任务数      double 
     ,cast( a.carproploss_tknum10w                                 as double)  as zhlp_0097            -- 核损通过金额3万-10万任务数       double 
     ,cast( a.carproploss_tknumover10w                             as double)  as zhlp_0098            -- 核损通过金额10万以上任务数       double 
     ,cast( a.carproploss_deviation_rate                           as double)  as zhlp_0100            -- 定损偏差率                       double
     ,cast( b.parts_change_rate                                    as double)  as zhlp_0146            -- 可修复件更换比（查勘定损岗）     double
     ,cast( b.anti_devote                                          as double)  as zhlp_0124            -- 打假增效减损贡献度               double
     ,cast( b.anti_amount                                          as double)  as zhlp_0125            -- 打假增效金额                     double 
     ,cast( a.a_pro_lock_toggle_rate                               as double)  as zhlp_0192            -- a项目-锁死触发率（损失标的口径）                   double
     ,cast( a.casecycle_below1w                                    as double)  as zhlp_0102            -- 万下结案周期                     double 
     ,cast( a.urge_rate                                            as double)  as zhlp_0103            -- 催办率                           double
     ,cast( b.customer_pleased                                     as double)  as zhlp_0126            -- 客户满意度                       double
     ,cast( 'I'                                                    as string)  as etl_stat_cd          -- 数据状态代码                     string
     ,cast( ''                                                     as string)  as etl_sys_cd           --数据来源系统代码                  string
     ,cast( 'CH_ZYY.A_CEP_CHECKLOSS_EXAMINE_LBL'                   as string)  as etl_job              --源表名                            string
     ,cast( 'CLAIM_L_CAR_CHECK_LOSS_M.sh'                          as string)  as etl_src              --etl脚本名                         string
     ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_inst_dttm        --记录插入时间                      string
     ,cast( date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)  as etl_upd_dttm         --数据更新时间                      string
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ch_zyy.a_cep_checkloss_examine_lbl a 
inner join ${table_tmp_1} b
  on a.usercode = b.usercode and replace(a.reportdate,'-','') = b.datadate
left join ch_zjc.clmbusi_prpduser  c
  on a.usercode = c.usercode
left join ${owner_1}.employee_company_structure_bussiness_A d
    on c.comcode = d.company_no
left join ch_zyy_zhlp.dt_t_pub_policy_region_cfg e   
  on c.comcode = e.org_code 
"

# 插入 send 表 
query_3="
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}')
select 
  a.reportdate           -- 统计日期（YYYY-MM-dd）          
  ,a.username             -- 理赔人员姓名                    
  ,a.usercode             -- 理赔人员工号                    
  ,a.comcode              -- 所属机构代码                    
  ,a.comcode1             -- 省份城市机构代码                
  ,a.comcode2             -- 二级机构代码                    
  ,a.comcode3             -- 三级机构代码                    
  ,a.comcode4             -- 四级机构代码                    
  ,a.comcode5             -- 五级机构代码                    
  ,a.comcode6             -- 六级机构代码                    
  ,a.province_code        -- 行政区_省代码                   
  ,a.city_code            -- 行政区_市代码                   
  ,a.county_code          -- 行政区_区代码                   
  ,a.zhlp_0091            -- 现场查勘（复勘）人伤件数        
  ,a.zhlp_0092            -- 现场查勘（复勘）非人伤件数      
  ,a.zhlp_0093            -- 线上查勘件数                    
  ,a.zhlp_0094            -- 核损通过金额0提交任务数         
  ,a.zhlp_0095            -- 核损通过金额0-1万任务数         
  ,a.zhlp_0096            -- 核损通过金额1万-3万交任务数     
  ,a.zhlp_0097            -- 核损通过金额3万-10万任务数      
  ,a.zhlp_0098            -- 核损通过金额10万以上任务数      
  ,a.zhlp_0100            -- 定损偏差率                      
  ,a.zhlp_0146            -- 可修复件更换比（查勘定损岗）    
  ,a.zhlp_0124            -- 打假增效减损贡献度              
  ,a.zhlp_0125            -- 打假增效金额                    
  ,a.zhlp_0192            -- a项目-锁死触发率（损失标的口径）
  ,a.zhlp_0102            -- 万下结案周期                    
  ,a.zhlp_0103            -- 催办率                          
  ,a.zhlp_0126            -- 客户满意度                      
  ,'D' as etl_stat_cd          -- 数据状态代码                    
  ,a.etl_sys_cd           --数据来源系统代码                 
  ,a.etl_job              --源表名                           
  ,a.etl_src              --etl脚本名                        
  ,a.etl_inst_dttm        --记录插入时间                     
  ,a.etl_upd_dttm         --数据更新时间                     
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (
  select *, row_number() over(partition by reportdate,usercode order by etl_upd_dttm desc) rn --排序字段
  from ${table} t
  where replace(t.reportdate,'-','') in ( 
    select max(datadate) from ${table_tmp_1} 
  )
) a
left join ${table_tmp_part}  b
  on a.reportdate = b.reportdate and a.usercode = b.usercode
where a.rn = 1 
  and b.reportdate is null
union all
select 
  a.reportdate           -- 统计日期（YYYY-MM-dd）          
  ,a.username             -- 理赔人员姓名                    
  ,a.usercode             -- 理赔人员工号                    
  ,a.comcode              -- 所属机构代码                    
  ,a.comcode1             -- 省份城市机构代码                
  ,a.comcode2             -- 二级机构代码                    
  ,a.comcode3             -- 三级机构代码                    
  ,a.comcode4             -- 四级机构代码                    
  ,a.comcode5             -- 五级机构代码                    
  ,a.comcode6             -- 六级机构代码                    
  ,a.province_code        -- 行政区_省代码                   
  ,a.city_code            -- 行政区_市代码                   
  ,a.county_code          -- 行政区_区代码                   
  ,a.zhlp_0091            -- 现场查勘（复勘）人伤件数        
  ,a.zhlp_0092            -- 现场查勘（复勘）非人伤件数      
  ,a.zhlp_0093            -- 线上查勘件数                    
  ,a.zhlp_0094            -- 核损通过金额0提交任务数         
  ,a.zhlp_0095            -- 核损通过金额0-1万任务数         
  ,a.zhlp_0096            -- 核损通过金额1万-3万交任务数     
  ,a.zhlp_0097            -- 核损通过金额3万-10万任务数      
  ,a.zhlp_0098            -- 核损通过金额10万以上任务数      
  ,a.zhlp_0100            -- 定损偏差率                      
  ,a.zhlp_0146            -- 可修复件更换比（查勘定损岗）    
  ,a.zhlp_0124            -- 打假增效减损贡献度              
  ,a.zhlp_0125            -- 打假增效金额                    
  ,a.zhlp_0192            -- a项目-锁死触发率（损失标的口径）
  ,a.zhlp_0102            -- 万下结案周期                    
  ,a.zhlp_0103            -- 催办率                          
  ,a.zhlp_0126            -- 客户满意度                      
  ,a.etl_stat_cd          -- 数据状态代码                    
  ,a.etl_sys_cd           --数据来源系统代码                 
  ,a.etl_job              --源表名                           
  ,a.etl_src              --etl脚本名                        
  ,a.etl_inst_dttm        --记录插入时间                     
  ,a.etl_upd_dttm         --数据更新时间                     
  ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_part} a
;
"

# 插入分区宽表
query_4="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
select 
  a.reportdate           -- 统计日期（YYYY-MM-dd）          
  ,a.username             -- 理赔人员姓名                    
  ,a.usercode             -- 理赔人员工号                    
  ,a.comcode              -- 所属机构代码                    
  ,a.comcode1             -- 省份城市机构代码                
  ,a.comcode2             -- 二级机构代码                    
  ,a.comcode3             -- 三级机构代码                    
  ,a.comcode4             -- 四级机构代码                    
  ,a.comcode5             -- 五级机构代码                    
  ,a.comcode6             -- 六级机构代码                    
  ,a.province_code        -- 行政区_省代码                   
  ,a.city_code            -- 行政区_市代码                   
  ,a.county_code          -- 行政区_区代码                   
  ,a.zhlp_0091            -- 现场查勘（复勘）人伤件数        
  ,a.zhlp_0092            -- 现场查勘（复勘）非人伤件数      
  ,a.zhlp_0093            -- 线上查勘件数                    
  ,a.zhlp_0094            -- 核损通过金额0提交任务数         
  ,a.zhlp_0095            -- 核损通过金额0-1万任务数         
  ,a.zhlp_0096            -- 核损通过金额1万-3万交任务数     
  ,a.zhlp_0097            -- 核损通过金额3万-10万任务数      
  ,a.zhlp_0098            -- 核损通过金额10万以上任务数      
  ,a.zhlp_0100            -- 定损偏差率                      
  ,a.zhlp_0146            -- 可修复件更换比（查勘定损岗）    
  ,a.zhlp_0124            -- 打假增效减损贡献度              
  ,a.zhlp_0125            -- 打假增效金额                    
  ,a.zhlp_0192            -- a项目-锁死触发率（损失标的口径）
  ,a.zhlp_0102            -- 万下结案周期                    
  ,a.zhlp_0103            -- 催办率                          
  ,a.zhlp_0126            -- 客户满意度                      
  ,a.etl_stat_cd          -- 数据状态代码                    
  ,a.etl_sys_cd           --数据来源系统代码                 
  ,a.etl_job              --源表名                           
  ,a.etl_src              --etl脚本名                        
  ,a.etl_inst_dttm        --记录插入时间                     
  ,a.etl_upd_dttm         --数据更新时间                     
  ,a.rowlock
from ${table_tmp_part} a
;
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

Shlog "INFO" "query_1-可修复件更换比（查勘定损岗），打假增效减损贡献度，打假增效金额，客户满意度"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"


#############
##生成最终结果表
#############
Shlog "INFO" "query_2-智慧理赔效能监控-查勘定损岗指标明细数据 融合到 part 表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-智慧理赔效能监控-查勘定损岗指标明细数据 融合到 send 分区表"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_4-智慧理赔效能监控-查勘定损岗指标明细数据 融合到分区表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"


#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_CAR_CHECK_LOSS_M" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_CAR_CHECK_LOSS_M.sh"   ${logfile}
Shlog "INFO" "智慧理赔效能监控-查勘定损岗指标明细数据"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

