#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh
#脚本功能:      维修资源_配件商名称清单
#编写人  :      panwei         /* 2021-03-15 淼姐新增需求，增加配件商名称清单*/
#编写日期:      2021-02-02
#修改记录:
# sh CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh -s 2021-02-03 -e 2021-02-04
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

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST"

tmp_table_send="${owner_2}.TEMP_CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST_SEND"
table="${owner_2}.CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST"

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

#
query_1="
select date_sub('${currenttime}',1)                                          as Stat_Dt       ,  --统计时间
       'ZHLP_0499'                                                           as Quota_Type    ,  --指标分类
       t1.Auto_parts_supplier_code                                           as Fac_Cd        ,  --厂商代码
       t1.Auto_parts_supplier_name                                           as Fac_Nm        ,  --厂商名称                                                                
       t1.Supply_scope                                                       as Org_No_1      ,  --地区代码
       e.levl_2_cmpn_no                                                      as Org_No_2      ,  --二级机构代码
       e.levl_3_cmpn_no                                                      as Org_No_3      ,  --三级机构代码
       e.levl_4_cmpn_no                                                      as Org_No_4      ,  --四级机构代码
       e.levl_5_cmpn_no                                                      as Org_No_5      ,  --五级机构代码
       e.levl_6_cmpn_no                                                      as Org_No_6      ,  --六级机构代码
       t_pub_policy_region_cfg.province_code                                 as Prvc_Cd       ,  --行政区_省代码
       t_pub_policy_region_cfg.city_code                                     as City_Cd       ,  --行政区_市代码
       t_pub_policy_region_cfg.county_code                                   as Coty_Cd       ,  --行政区_区代码
       'I'                                                                   as Etl_Stat_Cd   ,  --数据状态代码
       ''                                                                    as Etl_Sys_Cd    ,  --数据来源系统代码
       'CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh'                           as Etl_Job       ,  --Etl脚本名
       '${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO'                           as Etl_Src       ,  --源表名
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Inst_Dttm ,  --记录插入时间
       date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as Etl_Upd_Dttm  ,  --数据更新时间
       concat(unix_timestamp('${currenttime}','yyyy-MM-dd'),'000')           as rowlock
  from ${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO  t1
 left join ch_zyy_zhlp.employee_company_structure_bussiness_A e
   on  e.company_no=t1.Supply_scope
 left join ch_zyy_zhlp.dt_t_pub_policy_region_cfg t_pub_policy_region_cfg
   on e.company_no = t_pub_policy_region_cfg.org_code
 where t1.cooperationstatus = '1'
"

#指标数据插入投递表
query_2="
alter table ${tmp_table_send} drop if exists partition(part_zone='$delete_part_zone');
alter table ${tmp_table_send} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${tmp_table_send} partition(part_zone = '${part_zone}')
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Fac_Cd                 ,
       t1.Fac_Nm                 ,      
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       'D' as Etl_Stat_Cd        ,    
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table} t1
left join ${table_tmp_1} t2
  on t1.Stat_Dt = t2.Stat_Dt
 and t1.Fac_Cd  = t2.Fac_Cd
 and t1.Quota_Type = t2.Quota_Type
 and t1.Org_No_1 = t2.Org_No_1
where t1.part_zone = '${part_zone}' 
and t2.Quota_Type is null
union all
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Fac_Cd                 ,
       t1.Fac_Nm                 ,
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       t1.Etl_Stat_Cd            ,    
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table_tmp_1} t1
;
"

#  结果表
query_3="
alter table ${table} add if not exists partition(part_zone='$part_zone');
insert overwrite table ${table} partition(part_zone='$part_zone')
select t1.Stat_Dt                ,
       t1.Quota_Type             ,
       t1.Fac_Cd                 ,
       t1.Fac_Nm                 ,     
       t1.Org_No_1               ,
       t1.Org_No_2               ,
       t1.Org_No_3               ,
       t1.Org_No_4               ,
       t1.Org_No_5               ,
       t1.Org_No_6               ,
       t1.Prvc_Cd                ,
       t1.City_Cd                ,
       t1.Coty_Cd                ,
       t1.Etl_Stat_Cd            ,
       t1.Etl_Sys_Cd             ,
       t1.Etl_Job                ,
       t1.Etl_Src                ,
       t1.Etl_Inst_Dttm          ,
       t1.Etl_Upd_Dttm           ,
       t1.rowlock                
from ${table_tmp_1} t1

"

#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-指标数据插入投递表"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${tmp_table_send}" "${source_para}"

Shlog "INFO" "query_3"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table}" "${source_para}"

#发送数据到kafka#加载认证配置
KINIT_PARAM_S=$KINIT_PARAM
Shlog "INFO" "发送数据到kafka"   ${logfile}
Send_Json_Rowlock "CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST" "${logfile}" "${KINIT_PARAM_S}" "${source_para}"

Shlog "INFO" "CLAIM_QUOTA_BUSINESS_BRDPART_NAME_LIST.sh"   ${logfile}
Shlog "INFO" "维修资源_配件商名称清单"   ${logfile}

Refresh_Table "${owner_2}" "${table_tmp_1}" "${logfile}"
Refresh_Table "${owner_2}" "${tmp_table_send}" "${logfile}"
Refresh_Table "${owner_2}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

