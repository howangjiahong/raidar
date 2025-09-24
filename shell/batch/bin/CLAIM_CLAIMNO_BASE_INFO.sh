#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CLAIMNO_BASE_INFO.sh
#脚本功能:      宽表-立案基本信息-宽表生成逻辑
#编写人  :      panwei
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_CLAIMNO_BASE_INFO.sh -s 2021-02-01 -e 2021-01-31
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
ACTION="inc"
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
        elif [ "$1" = "-ac" ]
        then
                shift 1
                ACTION="$1"
        else
                Usage
    fi
        shift 1
done

UNION=""
if [ "${ACTION}" = "all" ]
then UNION="--"
fi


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

twodaysago=`date -d "$v_end_date -2 day" +%Y%m%d`

part_zone=${v_end_date//-/}
part_zone_yesterday=${v_beg_date//-/}
currenttime=${v_end_date}

owner_1=${CH_ZZT_ZHLP}


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp="${owner_1}.TMP_CLAIM_CLAIMNO_BASE_INFO"
table_inc="${owner_1}.CLAIM_CLAIMNO_BASE_INFO_INC"
table_all="${owner_1}.CLAIM_CLAIMNO_BASE_INFO_ALL"
table="${owner_1}.CLAIM_CLAIMNO_BASE_INFO"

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
select 
     a1.registno
    ,b1.accidentno
from ch_zjc.clmbusi_prplaccidentcaserelated a1      
    inner join 
    (
        select 
            accidentno 
        from ch_zjc.clmbusi_prplaccidentlossitems   
        where itemno > '001'                          
            and itemid like 'C%'                    
            and dml_type != 'D'
    ) b1
      on a1.accidentno = b1.accidentno              
    where a1.dml_type != 'D'
union 
select 
     a2.registno
    ,b2.accidentno
from ch_zjc.clmbusi_prplaccidentcaserelated a2      
    inner join 
    (
        select 
            b21.accidentno 
        from 
            (
             select accidentno,belongtoitemid 
             from ch_zjc.clmbusi_prplaccidentlossitems        
             where itemid like 'W%'
                   and dml_type != 'D'
            )b21
        left join 
            (
             select itemid
             from ch_zjc.clmbusi_prplaccidentlossitems        
             where itemno = '001'
                   and itemid like 'C%'
                   and dml_type != 'D'
            )b22
        on b21.belongtoitemid = b22.itemid
        where b22.itemid is null
    ) b2
      on a2.accidentno = b2.accidentno
    where a2.dml_type != 'D'
"


query_2="
insert overwrite table ${table_inc} 
    select  t0.claimno                                                                        as claimno             
               ,t0.registno                                                                      as registno            
               ,t0.damageflag                                                                    as damageflag          
               ,case when (t0.recaseno < 1 or t0.recaseno is null) then '0' else '1' end         as recase_status       
               ,t0.endcasedate                                                                   as endcasedate         
               ,case when t0.endcasedate is null then 0 else 1 end                               as endcase_status      
               ,t6.policy_comcode                                                                as policy_comcode      
               ,t7.check_comcode                                                                 as check_comcode      
               ,t0.sumpaid                                                                       as sumpaid             
               ,t2.sumdutypaid                                                                   as sumdutypaid         
               ,t2.responsibility_index                                                          as responsibility_index
               ,nvl(t5.check_flag,0)                                                             as check_flag          
               ,nvl(t3.itemid_flag,0)                                                            as itemid_flag         
               ,t4.checkercode                                                                   as checkercode       
               ,t4.checkername                                                                   as checkername       
               ,t8.isphonestraight                                                               as isphonestraight     
               ,'I'                                                                              as etl_stat_cd         
               ,''                                                                               as etl_sys_cd          
               ,'CLAIM_CLAIMNO_BASE_INFO.sh'                                                     as etl_job             
               ,'prplclaim'                                                                      as etl_src             
               ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                           as etl_inst_dttm       
               ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                           as etl_upd_dttm        
         from (
                select claimno
          from(
               select claimno from ch_zjc.clmbusi_prplclaim
               where to_date(operatetimeforhis) >= date_sub('${currenttime}',7) or 'all' = '${ACTION}' and dml_type <> 'D'
               union all
              select prplclaim.claimno
                    from ch_zjc.clmbusi_prplclaim prplclaim                                                                                                         
              inner join ch_zjc.clmbusi_prplaccidentcaserelated prplaccidentcaserelated
                      on prplclaim.registno = prplaccidentcaserelated.registno
              inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck 
                      on prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
              inner join ch_zjc.clmbusi_prpduser prpduser
                      on prplaccidentcheck.checkercode = prpduser.usercode
              where to_date(prpduser.operatetimeforhis) >= date_sub('${currenttime}',7) or 'all' = '${ACTION}'
              )
              group by claimno
          ) t1
    left join ch_zjc.clmbusi_prplclaim t0
	       on t0.claimno = t1.claimno          
    left join (select c.claimno                                              as claimno              
                      ,max(c.sumdutypaid)                                    as sumdutypaid          
                      ,sum(c.responsibility_index)                           as responsibility_index        
                from  (
                       select  a.claimno 
                              ,a.sumdutypaid 
                              ,b.compensateno 
                              ,round((b.sumdutypaid / (b.indemnitydutyrate / 100)), 2) as responsibility_index
                         from ch_zjc.clmbusi_prplclaim a                              
                   inner join ch_zjc.clmbusi_prplcompensate b                   
                           on a.claimno = b.claimno
                        where b.compensatemode in ('1', '2')             
                          and b.underwriteflag in ('1', '3')            
                          and b.classcode = 'D'                         
                          and b.validstatus is null                     
                          and b.indemnityduty in ('0', '1', '2', '3')   
                          and b.indemnitydutyrate <> 0                  
                          and b.indemnitydutyrate >= 10                  
                          and b.sumdutypaid / (b.indemnitydutyrate / 100) >= 100
                          and a.dml_type != 'D'
                          and b.dml_type != 'D'
                        group by a.claimno 
                                 ,a.sumdutypaid 
                                 ,b.compensateno 
                                 ,round((b.sumdutypaid / (b.indemnitydutyrate / 100)), 2)
                       ) c
               group by c.claimno
              ) t2
           on t1.claimno = t2.claimno
    left join (select c.claimno                                                        as claimno              --立案号
                      ,'1'                                                             as itemid_flag          --单车撞人或双车及以上案件 1 是 0 否               
                 from (select a.claimno                                              --立案号
                         from ch_zjc.clmbusi_prplclaim a                            --立案基本信息表
                   inner join ${table_tmp} b     --事故案件关联信息表
                          on a.registno = b.registno                              --报案号
                       where a.dml_type != 'D'
                      ) c
               ) t3
           on t1.claimno = t3.claimno               
    
    left join (select e.claimno                                                      as claimno              --立案号
                      ,e.usercode                                                    as checkercode          --查勘员代码
                      ,e.username                                                    as checkername          --查勘员姓名
                 from ( select a.claimno                                              --立案号
                              ,d.usercode                                              --查勘员代码
                              ,d.username                                              --查勘员姓名
                          from ch_zjc.clmbusi_prplclaim a                            --立案基本信息表
                          inner join ch_zjc.clmbusi_prplaccidentcaserelated b     --事故案件关联信息表
                              on a.registno = b.registno                              --报案号
                          inner join  ch_zjc.clmbusi_prplaccidentcheck c              --事故查勘信息基本表
                              on b.accidentno = c.accidentno
                          inner join ch_zjc.clmbusi_prpduser d
                              on c.checkercode = d.usercode
                          where a.dml_type != 'D'
                              and b.dml_type != 'D'
                              and c.dml_type != 'D'
                              and d.dml_type != 'D'
                      )e
               ) t4
            on t1.claimno = t4.claimno
    
    left join (select a.claimno    as claimno              
                      ,'1'         as check_flag              
                 from ch_zjc.clmbusi_prplclaim a                        
           inner join ch_zjc.clmbusi_prplregist b                 
                   on a.registno = b.registno
           inner join ch_zjc.clmbusi_prplaccidentcaserelated c    
                   on b.registno = c.registno
           inner join ch_zjc.clmbusi_prplaccidentcheck d          
                   on c.accidentno = d.accidentno
                where a.dml_type != 'D'
                  and b.dml_type != 'D'
                  and c.dml_type != 'D'
                  and d.dml_type != 'D'
               ) t5
           on t1.claimno = t5.claimno
    
    left join (select a.claimno      as claimno              
                     ,b.comcode      as policy_comcode       
       
                from ch_zjc.clmbusi_prplclaim a                        
          inner join ch_zjc.clmbusi_prplregist b                 
                  on a.registno = b.registno
               where a.dml_type != 'D'
                 and b.dml_type != 'D'
    
               ) t6
           on t1.claimno = t6.claimno
           
    left join (select prplclaim.claimno                                                   as claimno              --立案号
                     ,prpduser.comcode                                                    as check_comcode        --查勘机构
                from ch_zjc.clmbusi_prplclaim prplclaim                                                          --立案基本信息表                                                    
          inner join ch_zjc.clmbusi_prplaccidentcaserelated   prplaccidentcaserelated                   --事故案件关联表
                  on prplclaim.registno = prplaccidentcaserelated.registno
          inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck                                    --事故查勘信息基本表
                  on prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
          inner join ch_zjc.clmbusi_prpduser prpduser                                                      --员工代码表
                  on prplaccidentcheck.checkercode = prpduser.usercode
               where prplclaim.dml_type != 'D'
                 and prplaccidentcaserelated.dml_type != 'D'
                 and prplaccidentcheck.dml_type != 'D'
                 and prpduser.dml_type != 'D'
              ) t7
           on t1.claimno = t7.claimno

    left join (select prplclaim.claimno                     as claimno              --立案号
                      ,'0'                                  as isphonestraight      --是否电话直赔  
                 from ch_zjc.clmbusi_prplclaim prplclaim                                                          --立案基本信息表                                                    
           inner join ch_zjc.clmbusi_prplaccidentcaserelated   prplaccidentcaserelated                   --事故案件关联表
                   on prplclaim.registno = prplaccidentcaserelated.registno
           inner join ch_zjc.clmbusi_prplaccidentcheck prplaccidentcheck                                    --事故查勘信息基本表
                   on prplaccidentcaserelated.accidentno=prplaccidentcheck.accidentno
           inner join ch_zjc.clmbusi_prpduser prpduser                                                      --员工代码表
                   on prplaccidentcheck.checkercode = prpduser.usercode
           inner join ch_zjc.clmbusi_prplaccidentinfo prplaccidentinfo --事故信息表
                   on prplaccidentcaserelated.accidentno = prplaccidentinfo.accidentno
                where prplclaim.dml_type != 'D'
                  and prplaccidentcaserelated.dml_type != 'D'
                  and prplaccidentcheck.dml_type != 'D'
                  and prpduser.dml_type != 'D'
                  and prplaccidentinfo.dml_type != 'D'
                  and prplaccidentinfo.isphonestraight != '1'
    
               ) t8
          on t1.claimno = t8.claimno    
"

query_3="
select a.claimno             
         ,a.registno            
         ,a.damageflag          
         ,a.recase_status       
         ,a.endcasedate         
         ,a.endcase_status      
         ,a.policy_comcode      
         ,a.check_comcode      
         ,a.sumpaid             
         ,a.sumdutypaid         
         ,a.responsibility_index
         ,a.check_flag          
         ,a.itemid_flag         
         ,a.checkercode       
         ,a.checkername       
         ,a.isphonestraight     
         ,a.etl_stat_cd         
         ,a.etl_sys_cd          
         ,a.etl_job             
         ,a.etl_src             
         ,a.etl_inst_dttm       
         ,a.etl_upd_dttm
     from ${table_all} a
    where part_zone = '${part_zone_yesterday}'
"

query_4="
select a.claimno             
         ,a.registno            
         ,a.damageflag          
         ,a.recase_status       
         ,a.endcasedate         
         ,a.endcase_status      
         ,a.policy_comcode      
         ,a.check_comcode      
         ,a.sumpaid             
         ,a.sumdutypaid         
         ,a.responsibility_index
         ,a.check_flag          
         ,a.itemid_flag         
         ,a.checkercode       
         ,a.checkername       
         ,a.isphonestraight     
         ,a.etl_stat_cd         
         ,a.etl_sys_cd          
         ,a.etl_job             
         ,a.etl_src             
         ,a.etl_inst_dttm       
         ,a.etl_upd_dttm
     from ${table_inc} a
"

query_5="
alter table ${owner_1}.CLAIM_CLAIMNO_BASE_INFO_ALL drop if exists partition(part_zone='$twodaysago'); 
alter table ${owner_1}.CLAIM_CLAIMNO_BASE_INFO_ALL add if not exists partition(part_zone='$part_zone');
insert overwrite table ${owner_1}.CLAIM_CLAIMNO_BASE_INFO_ALL partition(part_zone='$part_zone')
select a.claimno             
         ,a.registno            
         ,a.damageflag          
         ,a.recase_status       
         ,a.endcasedate         
         ,a.endcase_status      
         ,a.policy_comcode      
         ,a.check_comcode      
         ,a.sumpaid             
         ,a.sumdutypaid         
         ,a.responsibility_index
         ,a.check_flag          
         ,a.itemid_flag         
         ,a.checkercode       
         ,a.checkername       
         ,a.isphonestraight     
         ,a.etl_stat_cd         
         ,a.etl_sys_cd          
         ,a.etl_job             
         ,a.etl_src             
         ,a.etl_inst_dttm       
         ,a.etl_upd_dttm
     from ${table} a
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_1-插入字段-立案号 单车撞人或双车及以上案件特殊处理 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-宽表-立案基本信息-宽表生成逻辑 到增量表"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table_inc}" "${source_para}"

Shlog "INFO" "query_3-插入前日分区全量数据"   ${logfile}
Insert_Overwrite "${query_3}" "${table}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-合并全量与增量数据"  ${logfile}
Merge_BySql "${table}" "${query_4}" "claimno" "${logfile}"  "${source_para}"

Shlog "INFO" "query_5-宽表-立案基本信息-宽表生成逻辑 到目标表"   ${logfile}
Insert_Partition "${query_5}" "${logfile}" "${table_all}" "${source_para}"

Shlog "INFO" "CLAIM_CLAIMNO_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-立案基本信息-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


