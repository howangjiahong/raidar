#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_DWS_RP_LESS1W_TSKNUM.sh
#脚本功能:      万下单证滞留案件数_清单
#编写人  :      hebinfeng
#编写日期:      2020-10-12
#修改记录:
# sh CLAIM_DWS_RP_LESS1W_TSKNUM.sh -s 2020-10-12 -e 2020-10-12 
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
monthage=`date -d "$v_end_date -31 day" +%Y%m%d`

part_zone=${v_end_date//-/}
currenttime=${v_end_date}

sub_day=7

owner_1="ch_zyy_zhlp"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_dws_rp_less1w_tsknum_1"
table_tmp_part="${owner_1}.tmp_claim_dws_rp_less1w_tsknum_part"
table_tmp_send="${owner_1}.tmp_claim_dws_rp_less1w_tsknum_send"

table="${owner_1}.claim_dws_rp_less1w_tsknum"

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
v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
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
create table if not exists ${table_tmp_1}
(
     statistic_time          string comment '统计时间（YYYY-MM-DD）'
    ,registno                string comment '报案号'
    ,licenseno               string comment '车牌号'
    ,starttime               string comment '任务开始时间（YYYY-MM-DD HH:mm:SS）'
    ,sumlossapproval_num     string comment '估损金额'
    ,casetp                  string comment '是否通赔'
    ,collectoperatercode     string comment '待处理人工号(事故单证收集齐全操作人代码 )'
    ,collectoperatername     string comment '待处理人姓名(事故单证收集齐全操作人姓名 )'
    ,comcode                 string comment '业务归属机构'
    ,comname                 string comment '机构中文名称'
    ,comcode1                string comment '地区代码'
    ,comname1                string comment '地区名称'
    ,comcode2                string comment '分公司代码 '
    ,comname2                string comment '分公司中文名称 '
    ,comcode3                string comment '中支公司代码 '
    ,comname3                string comment '中支公司中文名称 '
    ,comcode4                string comment '四级机构代码 '
    ,comname4                string comment '四级机构中文名称 '
    ,comcode5                string comment '五级机构代码 '
    ,comname5                string comment '五级机构中文名称 '
    ,comcode6                string comment '六级机构代码 '
    ,comname6                string comment '六级机构中文名称 '
    ,province_code           string comment '行政区_省代码'
    ,city_code               string comment '行政区_市代码'
    ,county_code             string comment '行政区_区代码'
    ,etl_stat_cd             string comment '数据状态代码'
    ,etl_sys_cd              string comment '数据来源系统代码'
    ,etl_job                 string comment 'Etl脚本名'
    ,etl_src                 string comment '源表名'
    ,etl_inst_dttm           string comment '记录插入时间（YYYY-MM-DD HH:MM:SS）'
    ,etl_upd_dttm            string comment '数据更新时间（YYYY-MM-DD HH:MM:SS）'
)
stored as parquet;


"

#-- 插入清单临时表
query_1="
select
     date_sub('${currenttime}',1)           as statistic_time        --'统计时间（YYYY-MM-dd'
    ,c.registno                             as registno            --'报案号'
    ,d.licenseno                               as licenseno
    ,concat(substr(d.reportdate,1,10),' ',d.reporthour) as starttime
    ,c.sumclaim                               as sumlossapproval_num
    ,d.casetp                                 as casetp
    ,''                                       as collectoperatercode
    ,''                                       as collectoperatername
    ,h.company_no                             as comcode               --'业务归属机构'
    ,h.cmpn_nm                                as comname               --'机构中文名称'
    ,h.levl_1_cmpn_no                         as comcode1              --'地区代码'
    ,h.levl_1_cmpn_nm                         as comname1              --'地区名称'
    ,h.levl_2_cmpn_no                         as comcode2              --'分公司代码 '
    ,h.levl_2_cmpn_nm                         as comname2              --'分公司中文名称 '
    ,h.levl_3_cmpn_no                         as comcode3              --'中支公司代码 '
    ,h.levl_3_cmpn_nm                         as comname3              --'中支公司中文名称 '
    ,h.levl_4_cmpn_no                         as comcode4              --'四级机构代码 '
    ,h.levl_4_cmpn_nm                         as comname4              --'四级机构中文名称 '
    ,h.levl_5_cmpn_no                         as comcode5              --'五级机构代码 '
    ,h.levl_5_cmpn_nm                         as comname5              --'五级机构中文名称 '
    ,h.levl_6_cmpn_no                         as comcode6              --'六级机构代码 '
    ,h.levl_6_cmpn_nm                         as comname6              --'六级机构中文名称 '
    ,i.province_code                         as province_code        --'行政区_省代码'
    ,i.city_code                               as city_code            --'行政区_市代码'
    ,i.county_code                             as county_code          --'行政区_区代码'
    ,'I'                                     as etl_stat_cd          --'数据状态代码'
    ,''                                     as etl_sys_cd           --'数据来源系统代码'
    ,'CLAIM_DWS_RP_LESS1W_TSKNUM.sh'        as etl_job              --'Etl脚本名'
    ,'CH_ZJC.CLMBUSI_PRPLCLAIM'             as etl_src              --'源表名'
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss') as etl_inst_dttm --'记录插入时间（YYYY-MM-dd HH:mm:SS）'
    ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss') as etl_upd_dttm  --'数据更新时间（YYYY-MM-dd HH:mm:SS）'
from 
( select
    a.registno
    ,sum(a.sumclaim) as sumclaim 
from ch_zjc.clmbusi_prplclaim a 
inner join 
    (
        select registno
        from ch_zjc.clmbusi_prplclaim 
        where endcasedate is null
        and dml_type != 'D'
        group by registno
    ) b
    on a.registno = b.registno
    where a.dml_type != 'D'
    group by a.registno
)c                                                          --案件立案基本信息表
inner join ch_zjc.clmbusi_prplregist d                      --案件基本信息表
    on c.registno = d.registno
inner join ch_zjc.clmbusi_prplaccidentcaserelated e           --事故案件关联信息表
    on d.registno = e.registno
left join ch_zjc.clmbusi_prplaccidentcertificate f           --事故单证收集表
    on e.accidentno = f.accidentno
left join ${owner_1}.employee_company_structure_bussiness_A h
    on d.comcode = h.company_no
left join ${owner_1}.dt_t_pub_policy_region_cfg i
    on  h.company_no = i.org_code    
where 
    ( 
        f.allcollecttime = ''
        or f.collectflag <> '1'
        or f.accidentno is null
    )
    and d.dml_type != 'D'
    and e.dml_type != 'D'
    and f.dml_type != 'D'
    and c.sumclaim > 0
    and c.sumclaim < 10000
    and datediff('${currenttime}',to_date(d.reportdate)) >  ${sub_day}

"

#-- 插入清单表
query_2="
select 
     statistic_time         
    ,registno             
    ,licenseno              
    ,starttime              
    ,sumlossapproval_num        
    ,casetp                 
    ,collectoperatercode    
    ,collectoperatername    
    ,comcode                
    ,comname                
    ,comcode1               
    ,comname1               
    ,comcode2               
    ,comname2               
    ,comcode3               
    ,comname3               
    ,comcode4               
    ,comname4               
    ,comcode5               
    ,comname5               
    ,comcode6               
    ,comname6               
    ,province_code          
    ,city_code              
    ,county_code            
    ,etl_stat_cd            
    ,etl_sys_cd             
    ,etl_job   
    ,etl_src                
    ,etl_inst_dttm          
    ,etl_upd_dttm                       
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_1}
"
query_3="
alter table ${table_tmp_send} drop if exists partition(part_zone='${v_monthday_lstm//-/}');
alter table ${table_tmp_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table_tmp_send} partition(part_zone='${part_zone}') 
select 
     a.statistic_time         
    ,a.registno             
    ,a.licenseno              
    ,a.starttime              
    ,a.sumlossapproval_num        
    ,a.casetp                 
    ,a.collectoperatercode    
    ,a.collectoperatername    
    ,a.comcode                
    ,a.comname                
    ,a.comcode1               
    ,a.comname1               
    ,a.comcode2               
    ,a.comname2               
    ,a.comcode3               
    ,a.comname3               
    ,a.comcode4               
    ,a.comname4               
    ,a.comcode5               
    ,a.comname5               
    ,a.comcode6               
    ,a.comname6               
    ,a.province_code          
    ,a.city_code              
    ,a.county_code            
    ,'D' as etl_stat_cd            
    ,a.etl_sys_cd             
    ,a.etl_job   
    ,a.etl_src                
    ,a.etl_inst_dttm          
    ,a.etl_upd_dttm                       
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from (select * from ${owner_1}.claim_dws_rp_less1w_tsknum where part_zone = '${part_zone}') a 
left join ${table_tmp_part} b
on a.statistic_time = b.statistic_time and a.registno = b.registno
where b.statistic_time is null and b.registno is null
union all
select 
     statistic_time         
    ,registno             
    ,licenseno              
    ,starttime              
    ,sumlossapproval_num        
    ,casetp                 
    ,collectoperatercode    
    ,collectoperatername    
    ,comcode                
    ,comname                
    ,comcode1               
    ,comname1               
    ,comcode2               
    ,comname2               
    ,comcode3               
    ,comname3               
    ,comcode4               
    ,comname4               
    ,comcode5               
    ,comname5               
    ,comcode6               
    ,comname6               
    ,province_code          
    ,city_code              
    ,county_code            
    ,etl_stat_cd            
    ,etl_sys_cd             
    ,etl_job   
    ,etl_src                
    ,etl_inst_dttm          
    ,etl_upd_dttm                       
    ,concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000') as rowlock
from ${table_tmp_part}
"


query_4="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select 
     statistic_time         
    ,registno             
    ,licenseno              
    ,starttime              
    ,sumlossapproval_num        
    ,casetp                 
    ,collectoperatercode    
    ,collectoperatername    
    ,comcode                
    ,comname                
    ,comcode1               
    ,comname1               
    ,comcode2               
    ,comname2               
    ,comcode3               
    ,comname3               
    ,comcode4               
    ,comname4               
    ,comcode5               
    ,comname5               
    ,comcode6               
    ,comname6               
    ,province_code          
    ,city_code              
    ,county_code            
    ,etl_stat_cd            
    ,etl_sys_cd             
    ,etl_job   
    ,etl_src                
    ,etl_inst_dttm          
    ,etl_upd_dttm                       
    ,rowlock
from ${table_tmp_part}
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" " " "${source_para}"

#装配QUERY到SP函数
Shlog "INFO" "query_1-万下单证滞留案件数 插入清单临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-万下单证滞留案件数 插入清单临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_part}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-万下单证滞留案件数 send数据"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table_tmp_send}" "${source_para}"

Shlog "INFO" "query_4-万下单证滞留案件数 插入清单表"   ${logfile}
Insert_Partition "${query_4}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_DWS_RP_LESS1W_TSKNUM" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"


Shlog "INFO" "CLAIM_DWS_RP_LESS1W_TSKNUM.sh"   ${logfile}
Shlog "INFO" "万下单证滞留案件数 清单"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

