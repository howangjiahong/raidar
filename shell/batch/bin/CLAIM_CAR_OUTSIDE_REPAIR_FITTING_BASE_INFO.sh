#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh --CLAIM_REPAIR_INFO.sh
#脚本功能:      宽表-修理厂基本信息-宽表生成逻辑
#编写人  :      wz
#编写日期:      2020-02-03
#修改记录:
# sh CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh -s 2021-02-07 -e 2021-02-08 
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

owner_1=${CH_ZZT_ZHLP} #主题层库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_1}.CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO"
table_tmp_1="${owner_1}.CLAIM_REPAIR_REGION_INFO"
table_tmp_2="${owner_1}.CLAIM_REPAIR_REGION_INFO_01"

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

# 插入分区宽表
query_0="
SELECT DISTINCT 
       C.LOSSAPPROVALID,
       C.ITEMID,
       C.SYSTEMCOMPCODE,
       G.COMCODE, --机构
       J.REGISTNO, --报案号
       CONCAT(SUBSTR(I.DAMAGESTARTDATE, 1, 10),' ',I.DAMAGESTARTHOUR) as DAMAGESTARTTIME, --出险时间
       J.ITEMNO, --车辆序号
       J.ACTUALLICENSENO, --车牌号
       E.LOSSAPPROVALCODE, --定损员工号
       E.LOSSAPPROVALNAME, --定损员姓名
       E.VERIFYCODE, --核损工号
       E.VERIFYNAME, --核损姓名
       E.VERIFYFINALDATE, --核损通过时间       
       C.REPAIRFACTORYCODE, --外修厂代码  外修公司
       C.REPAIRFACTORYNAME, --外修厂名称  外修公司
       D.REPAIRCODE,
       D.REPAIRNAME, --修理厂名称
       C.PARTSTANDARD, --配件标准名称,
       C.UNITPRICE, --定损单价,
       C.QUANTITY, --换件数量,
       C.SUMDEFLOSS, --总价 总定损金额,
       C.REFUNITPRICE*C.QUANTITY as REFUNITPRICE, --定损参考价,
       C.REFUNITPRICE*C.QUANTITY - C.SUMDEFLOSS as REDUCED_AMOUNT, --减损金额
       --E.VERIFYFINALDATE, --核损通过时间
       K.ENDCASEDATE, --结案时间
       NULL as ACCOUNTNAME,
       NULL as SUMPAID, --支付金额
       CASE WHEN K.CASETYPE='0' THEN '注销'
            WHEN K.CASETYPE='1' THEN '拒赔'
            WHEN K.CASETYPE='2' THEN '正常'
            WHEN K.CASETYPE='3' THEN '零结案'
            WHEN K.CASETYPE='4' THEN '注销申请'
            WHEN K.CASETYPE='5' THEN '拒赔申请'
            WHEN K.CASETYPE='6' THEN '零结案申请'
            ELSE K.CASETYPE END as CASETYPENAME, --案件状态 
       CASE
         WHEN L.BIDDINGMODEL = '0' AND
              L.REPAIRSTATUS IN ('2', '3', '4', '5', '6', '7', '8', '9', '10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as ACCEPTFLAG, --是否接单
       CASE
         WHEN L.BIDDINGMODEL = '0' AND
              L.REPAIRSTATUS IN ('2', '3', '4', '5', '6', '7', '8', '9', '10', '11') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as ACCEPTTIME, --接单时间
       CASE
         WHEN L.BIDDINGMODEL = '1' AND
              L.REPAIRSTATUS IN ('13', '14', '4', '5', '6', '7', '8', '9', '10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as QUATEFLAG, --是否报价
       CASE
         WHEN L.BIDDINGMODEL = '1' AND
              L.REPAIRSTATUS IN ('13', '14', '4', '5', '6', '7', '8', '9', '10', '11') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as QUATETIME, --报价时间
       CASE
         WHEN L.REPAIRSTATUS IN ('4', '5', '6', '7', '8', '9', '10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as PICKUPFLAG, --是否取件
       CASE
         WHEN L.REPAIRSTATUS IN ('4', '5', '6', '7', '8', '9', '10', '11') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as PICKUPTIME, --取件时间       
       CASE
         WHEN L.REPAIRSTATUS IN ('6', '7', '8', '9', '10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as REPAIRFLAG, --是否维修完成
       CASE
         WHEN L.REPAIRSTATUS IN ('6', '7', '8', '9', '10', '11') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as REPAIRTIME, --维修完成时间
       CASE
         WHEN L.REPAIRSTATUS IN ('8', '9', '10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as DELIVERFLAG, --是否送货完成
       CASE
         WHEN L.REPAIRSTATUS IN ('8', '9', '10', '11') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as DELIVERTIME, --送货完成时间
       CASE
         WHEN L.REPAIRSTATUS IN ('10', '11') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as REWORKFLAG, --是否返工
       CASE
         WHEN L.REPAIRSTATUS IN ('10') THEN
          '是'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as REWORKSUCCFLAG, --返工是否成功
       CASE
         WHEN L.REPAIRSTATUS IN ('10') THEN
          L.OPERATETIMEFORHIS
         ELSE
          NULL
       END as REWORKSUCCTIME, --返工完成时间    
       CASE
         WHEN L.REPAIRSTATUS = '2' THEN
          '接单失败'
         WHEN L.REPAIRSTATUS = '4' THEN
          '取件失败'
         WHEN L.REPAIRSTATUS = '6' THEN
          '维修失败'
         WHEN L.REPAIRSTATUS = '8' THEN
          '送货失败待返工'
         WHEN L.REPAIRSTATUS = '10' THEN
          '返工失败'
         WHEN L.REPAIRSTATUS = '13' THEN
          '报价失败'
         WHEN L.REPAIRSTATUS IS NOT NULL THEN
          '否'
         ELSE
          NULL
       END as IS_FAIL, --是否失败
       L.BIDDINGMODEL,
       L.REPAIRSTATUS,
       C.THIRDFACTORYFLAG, --1 外修 0 非外修
       L.COMPNAME,
       L.COMPCODE,
       E.LOSSAPPROVALMETHOD,
       E.VERIFYFLAG,  --核损标志
       G.MOBILE,  --手机号
       K.CASETYPE,  --案件状态
       'I',
       '',
       'CLAIM_REPAIR_INFO.sql.sh',
       'ch_zjc.clmbusi_prplcarcomponent',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
  FROM ch_zjc.clmbusi_prplcarcomponent C
 INNER JOIN ch_zjc.clmbusi_prplcarlossapproval E
    ON C.LOSSAPPROVALID = E.LOSSAPPROVALID
   AND C.ITEMID = E.ITEMID
   AND E.dml_type <> 'D'
 INNER JOIN ch_zjc.clmbusi_prplclaimlossitems J
    ON E.ITEMID = J.ITEMID
   AND J.ITEMTYPE = 'C'
   AND J.dml_type <> 'D'
 INNER JOIN ch_zjc.clmbusi_prplexternalrepair F
    ON C.LOSSAPPROVALID = F.LOSSAPPROVALID
   AND C.ITEMID = F.ITEMID
   AND F.dml_type <> 'D'
  LEFT JOIN ch_zjc.clmbusi_prpduser G
    ON E.LOSSAPPROVALCODE = G.USERCODE
   AND G.dml_type <> 'D'
  LEFT JOIN (SELECT REGISTNO, CASETYPE, ENDCASEDATE, DAMAGEFLAG
               FROM (SELECT REGISTNO,
                            CASETYPE,
                            ENDCASEDATE,
                            DAMAGEFLAG,
                            ROW_NUMBER() OVER(PARTITION BY REGISTNO ORDER BY TR_DECODES(AA.CASETYPE,'0','0','1','0','3','0','1') DESC ,NVL(AA.ENDCASEDATE,'9999-12-31 23:59:59') DESC) RN
                       FROM ch_zjc.clmbusi_prplclaim AA
                      WHERE AA.dml_type <> 'D'
                      --AND AA.CASETYPE NOT IN ('0', '1', '3') --注销/拒赔类型：0注销，1拒赔 ，3零结案
                         ) S
              WHERE RN = 1) K
    ON J.REGISTNO = K.REGISTNO
  LEFT JOIN ch_zjc.clmbusi_prplexternalcomponentmessage L
    ON L.ITEMID = C.ITEMID --同一损失标的
   AND L.ORIGINALID = C.EXTERNALAPPLYID --同一批次数据
   AND L.SYSTEMCOMPCODE = C.SYSTEMCOMPCODE
   AND L.ISPICK = '1'
   AND L.dml_type <> 'D'
  LEFT JOIN  (SELECT C.ITEMID
                   , C.REPAIRCODE REPAIRCODE
                   , C.REPAIRNAME REPAIRNAME
                   , C.ACCIDENTNO
                   ,ROW_NUMBER() OVER(PARTITION BY C.ITEMID ORDER BY C.INPUTTIME DESC) RN
     FROM  ch_zjc.clmbusi_prplrepairchannel C 
     WHERE C.dml_type <> 'D') D
    ON C.ITEMID = D.ITEMID AND  D.RN=1
  LEFT JOIN ch_zjc.clmbusi_prplaccidentinfo I
    ON D.ACCIDENTNO = I.ACCIDENTNO
   AND I.dml_type <> 'D'
 WHERE E.VERIFYFINALDATE IS NOT NULL
   AND C.dml_type <> 'D'
   AND C.THIRDFACTORYFLAG='1'

"


query_1="
 select province,
        city, 
        District, 
        factorycode,
        factoryname,
        comcode,        
       'I',
       '',
       'CLAIM_REPAIR_REGION_INFO.sh',
       'ch_zjc.clmbusi_prpdfactory',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
  from ch_zjc.clmbusi_prpdfactory a 
 where a.dml_type<>'D'
  and a.validStatus='1'  --有效状态    1,有效
  and a.factorytype in('11')  --修理厂类型：11,外修厂
"


query_2="
 select province,
        city, 
        District, 
        factorycode,
        factoryname,
        comcode,        
       'I',
       '',
       'CLAIM_REPAIR_REGION_INFO.sh',
       'ch_zjc.clmbusi_prpdfactory',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
  from ch_zjc.clmbusi_prpdfactory a 
 where a.dml_type<>'D'
"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Overwrite "${query_0}" "${table}" "${logfile}"  "${source_para}"

Shlog "INFO" "query_1-创建临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-创建临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "CLAIM_CAR_OUTSIDE_REPAIR_FITTING_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-外修厂信息-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_1}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################

