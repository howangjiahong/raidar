
#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PROP_LOSS_APPROVAL_INC.sh
#脚本功能:      宽表-定损单信息(财)-宽表生成逻辑
#编写人  :      panwei(test)
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PROP_LOSS_APPROVAL_INC.sh -s 2021-02-01 -e 2021-01-31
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

delete_part_zone=`date -d "$v_end_date -7 day" +%Y%m%d`

part_zone=${v_end_date//-/}
currenttime=${v_end_date}

owner_1="ch_zzt_zhlp_dev"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_1}.TMP_CLAIM_PROP_LOSS_APPROVAL_INC"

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
insert overwrite table ${table} partition(part_zone = '${part_zone}')
select  t1.lossapprovalid                     as lossapprovalid
              ,max(t1.lossapprovalcode)              as certa_usercode
              ,max(t2.username)                      as certa_username
              ,max(t3.verifyflag)                    as verifyflag
              ,max(t2.comcode)                       as certa_comcode
              ,max(t1.verifyenddate)                 as verifyenddate
          --    ,max(cast(t1.sumverifyloss as string)) as sumverifyloss
              ,max(cast(t1.sumverifyloss as decimal(22,9))) as sumverifyloss
              ,max(t4.registno)                      as registno      
              ,max(t4.comcode)                       as policy_comcode
              
         from ch_zjc.clmbusi_prplproplossapproval t1                     --财产定核损任务主表
    left join ch_zjc.clmbusi_prpduser t2                           --员工代码表
           on T1.lossapprovalcode = t2.usercode
          and t2.dml_type <> 'D'                    -- query_1
       
    left join (
                select a.verifyflag
                       ,a.lossapprovalid
                       ,b.registno
                  from  ch_zjc.clmbusi_prplproplossapproval a --财产定核损任务主表
             inner join (    select registno
                                    ,lossapprovalid
                               from ch_zjc.clmbusi_prpllossapprovaldet --定核损费用明细信息
                              where dml_type<>'D'
                              group by registno, lossapprovalid
                        ) b
                     on a.lossapprovalid = b.lossapprovalid
              ) t3 
           on t1.lossapprovalid = t3.lossapprovalid
    
    left join (    select a.lossapprovalid
                          ,c.registno
                          ,c.comcode
                     from ch_zjc.clmbusi_prplproplossapproval a                       --车辆定核损任务主表
               inner join ch_zjc.clmbusi_prpllossapprovaldet b                  --定核损费用明细信息
                       on a.lossapprovalid = b.lossapprovalid      
               inner join ch_zjc.clmbusi_prplregist c                                    --案件基本信息表
                       on b.registno = c.registno
                    where a.dml_type <> 'D'
                      and b.dml_type <> 'D'
                      and c.dml_type <> 'D'
               ) t4
           on t1.lossapprovalid = t4.lossapprovalid
            
      where T1.dml_type <> 'D'
      group by t1.lossapprovalid; 
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数Shlog "INFO" "query_1-宽表-定损单信息(人)-宽表生成逻辑"   ${logfile}
Insert_Partition "${query_1}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "CLAIM_PROP_LOSS_APPROVAL_INC.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(财)-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


