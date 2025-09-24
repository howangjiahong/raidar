#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_QUOTA_MODEL_01.sh
#脚本功能:      模型类指标信息
#编写人  :      developers_name liyang
#编写日期:      2020-09-21 初次编写的日期           
#修改记录:                  
###############################################################################

#############################传入参数判断及取值#################################
#get information
run_info="$@"
sh_name=`echo $0|xargs basename`
sevendaysago=`date +%Y%m%d -d '-7 days'`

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
#sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`
part_zone=${v_end_date//-/}
currenttime=${v_end_date}

v_monthday_lstm=`get_lastmonth_day $v_end_date` ##上月当日
delete_part_zone=${v_monthday_lstm//-/}

owner_1="ch_zzt_zhlp" #主题层库
owner_2="ch_zyy_zhlp" #应用层落地库

#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_2}.tmp_table_cheng"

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
v_year_first=`get_year_first $v_beg_date`   ##年初
##v_month_first_lstm=`get_lastmonth_first $v_beg_date` ##上月初
##v_month_end=`get_lastmonth_end $v_beg_date` #上月末
##v_monthday_lstm=`get_lastmonth_day $v_beg_date` ##上月当日
v_year_first_lst=`get_year_first_same_term $v_beg_date` ##上年年初
##v_year_end_lst=`get_laster_year_end $v_beg_date` ##上年年末
##v_month_first_lst=`get_month_first_same_term $v_beg_date` ##上年月初
##v_beg_date_lst=`get_same_term $v_beg_date` ##上年当日
##################################################################
    
#############################
# SQL语句赋值
#############################
#说明query功能

# 创建临时表
query_1="
drop table ch_zyy_zhlp_dev.tmp_fgs_zhlp_0036_temp1;

create table ch_zyy_zhlp_dev.tmp_fgs_zhlp_0036_temp1 as
select prplclaim.registno, --报案号
prplclaim.claimno, --立案号
                    prplaccidentcheck.checkercode,  --查勘员工号
                    prpduser.username, --查勘员姓名
                    prpduser.comcode, --查勘员所属机构代码
                    prplaccidentcaserelated.licenseno, --车牌号码
                   concat_ws(' ',substr(prplaccidentinfo.damagestartdate,1,10), prplaccidentinfo.damagestarthour) as damagedatehour, --出险日期时间
                   prplriskrespruleinfo.rulename, --规则名称
                   max(prplclaim.sumclaim) as sumclaim, --总估损金额
                   max(prplfraudriskmain.fraudrecovermoney) as fraudrecovermoney --欺诈挽回金额
                from ch_zyy_zhlp_dev.tmp_lm_fanqizha_prplclaim prplclaim
                inner join (select t.registno,t.endcasedate endcasedate,t.recancelflag,t.casetype,
                row_number() over(partition by t.registno order by t.endcasedate desc) rn
                from  ch_zyy_zhlp_dev.tmp_lm_fanqizha_prplclaim t
                where T.dml_type<>'D') t1
                on prplclaim.registno=t1.registno
                and t1.rn=1
               inner join ch_zjc.clmbusi_prplriskrespruleinfo prplriskrespruleinfo
                 on t1.registno = prplriskrespruleinfo.registno
                 inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated --事故案件关联信息表
                   on t1.registno = prplaccidentcaserelated.registno
                inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
                   on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
                 inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck --事故查勘信息基本表
                 on prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
                 inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
                on prplaccidentcheck.checkercode = prpduser.usercode 
               inner join (select registno --报案号
                                ,caseflag
                                ,fraudrecovermoney as fraudrecovermoney --欺诈挽回金额
                                ,row_number() over(partition by registno order by operatetimeforhis desc) rn
                            from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
                           where dml_type<>'D') prplfraudriskmain
                  on prplriskrespruleinfo.registno = prplfraudriskmain.registno
                 and prplfraudriskmain.rn=1
                 and prplfraudriskmain.caseflag in ('1', '2') --1欺诈,2疑似欺诈
               where t1.recancelflag is null --剔除重开案件
                 and prplriskrespruleinfo.nodetype in ('check') --certa定损 check查勘
                 and to_date(t1.endcasedate) = '2021-01-04' --理赔反欺诈风险标识主表
                 and prplclaim.dml_type<>'D'
                 and prplriskrespruleinfo.dml_type<>'D'
                 and prplaccidentcaserelated.dml_type<>'D'
                 and prplaccidentinfo.dml_type<>'D'
                 and prplaccidentcheck.dml_type<>'D'
                 and prpduser.dml_type<>'D'
                 group by prplclaim.registno, --报案号
                 prplclaim.claimno, --立案号
                   prplaccidentcheck.checkercode,  --查勘员工号
                    prpduser.username, --查勘员姓名
                    prpduser.comcode, --查勘员所属机构代码
                    prplaccidentcaserelated.licenseno, --车牌号码
                   concat_ws(' ',substr(prplaccidentinfo.damagestartdate,1,10), prplaccidentinfo.damagestarthour) , --出险日期时间
                   prplriskrespruleinfo.rulename --规则名称                  
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

Insert_Partition "${query_1}" "${logfile}" "${table}" "${source_para}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################
