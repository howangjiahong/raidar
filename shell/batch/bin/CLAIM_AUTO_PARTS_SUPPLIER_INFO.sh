#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_AUTO_PARTS_SUPPLIER_INFO.sh
#脚本功能:      宽表-配件商基本信息-宽表生成逻辑
#编写人  :      wz
#编写日期:      2020-02-02
#修改记录:
# sh CLAIM_AUTO_PARTS_SUPPLIER_INFO.sh -s 2020-09-17 -e 2020-09-17 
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

owner_1="ch_zzt_zhlp_dev"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.claim_auto_parts_supplier_info_1"
table="${owner_1}.claim_auto_parts_supplier_info"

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

# 创建临时表
query_0="
select distinct 
       prpdautodistributor.autodistributorcode,    --汽配商代码
       prpdautodistributor.autodistributorname,    --汽配商名称
       prpdautodistributor.supplyscopecode         --供货范围
  from ch_zjc.clmbusi_prpdautodistributor  prpdautodistributor --汽配商信息表
 inner join  (select distinct sellerid,ccicinquiryno 
               from ch_zjc.clmbusi_prplreceptioninquiryinfo --询价信息返回表
              where nvl(sellerid,'')<>'' ) as prplreceptioninquiryinfo
    on prpdautodistributor.autodistributorcode = prplreceptioninquiryinfo.sellerid
 inner join (select distinct lossapprovalid,inquiryno
                from ch_zjc.clmbusi_prplcarcomponenttrack
               where dml_type<>'D'
                 and nvl(dml_type,'')<>''
                 and nvl(lossapprovalid,'')<>''
                 and nvl(inquiryno,'')<>'') as prplcarcomponent --将prplcarcomponenttrack表根据lossapprovalid,inquiryno去重
    on prplcarcomponent.inquiryno = prplreceptioninquiryinfo.ccicinquiryno
 inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --理赔涉案车辆标的 定核损任务主表
    on prplcarcomponent.lossapprovalid=prplcarlossapproval.lossapprovalid
 where prplcarlossapproval.verifyflag in ('1', '3') -- 核损标志：--核损标志(0初始值/1通过/2不通过/3自动核损通过/8已经被核损过/9待核损)
   and prplcarlossapproval.dml_type<>'D'
   and prpdautodistributor.cooperationstatus='1' 
   and prpdautodistributor.dml_type<>'D'
"

# 插入分区宽表
query_1="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
select Auto_parts_supplier_code,  --汽配商代码
       Auto_parts_supplier_name,  --汽配商名称
       supplyscopecode1,     --供货范围
       'I',
       '',
       'CLAIM_AUTO_PARTS_SUPPLIER_INFO.sh',
       'ch_zjc.clmbusi_prpdautodistributor',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
 from  ${table_tmp_1}  --汽配商信息表
 lateral view explode(split(Supply_scope,',')) t as supplyscopecode1
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_0-插入字段-供货商代码,供货商名称,供货范围 到临时表"   ${logfile}
Insert_Overwrite "${query_0}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_1-定损单信息(车)-宽表数据融合"   ${logfile}
Insert_Partition "${query_1}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "CLAIM_AUTO_PARTS_SUPPLIER_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-配件商信息-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

