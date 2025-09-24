
#!/bin/bash
###############################################################################
#脚本名称:      TMP_CLAIM_CLAIMNO_BASE_INFO_INC.sh
#脚本功能:      宽表-定损单信息(财)-宽表生成逻辑
#编写人  :      panwei(test)
#编写日期:      2021-02-01
#修改记录:
# sh TMP_CLAIM_CLAIMNO_BASE_INFO_INC.sh -s 2021-02-01 -e 2021-01-31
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
table_tmp_1="${owner_1}.TMP_CLAIM_CLAIMNO_BASE_INFO_01"
table="${owner_1}.TMP_CLAIM_CLAIMNO_BASE_INFO_INC"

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
insert overwrite table ${table} partition(part_zone = '${part_zone}')
    select t1.claimno                                                                   as claimno             
           ,max(t1.registno)                                                            as registno            
           ,max(t1.damageflag)                                                          as damageflag          
           ,max(case when (t1.recaseno < 1 or recaseno is null) then '0' else '1' end)  as recase_status       
           ,max(t1.endcasedate)                                                         as endcasedate         
           ,max(case when endcasedate is null then 0 else 1 end)                        as endcase_status      
           ,max(t6.comcode)                                                             as policy_comcode      
           ,max(t4.comcode)                                                             as check_comcode       
           ,max(t1.sumpaid)                                                             as sumpaid             
           ,max(t2.sumdutypaid)                                                         as sumdutypaid         
           ,max(t2.responsibility_index)                                                as responsibility_index
           ,max(case when t5.registno is not null then 1 else 0 end)                    as check_flag          
           ,max(case when t3.registno is not null then 1 else 0 end)                   as itemid_flag         
           ,max(t4.usercode)                                                            as checkercode         
           ,max(t4.username)                                                            as checkername         
           ,max(case when t7.accidentno is not null then '0' else '' end)                 as isphonestraight     
           ,cast('I' as string)                                                         as etl_stat_cd         
           ,cast(''  as string)                                                         as etl_sys_cd          
           ,cast('CLAIM_CLAIMNO_BASE_INFO.sh' as string)                                as etl_job             
           ,cast('prplclaim' as string)                                                 as etl_src             
           ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)      as etl_inst_dttm       
           ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string)      as etl_upd_dttm        

      from ch_zjc.clmbusi_prplclaim t1   -- query_1(1)
      
 left join ( select c.claimno                                                         as claimno              
                    ,max(c.sumdutypaid)                                               as sumdutypaid          
                    ,sum(c.responsibility_index)                                      as responsibility_index 
               from (
                     select a.claimno 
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
                   )c
           group by c.claimno                 
            ) t2 
        on t1.claimno = t2.claimno      -- query_1(2)

 left join  ch_zzt_zhlp_dev.tmp_claim_claimno_base_info_01 t3   -- query_3(1)
        on  t1.registno = t3.registno
        
 left join  ( select b.registno                                              --立案号
                     ,d.usercode                                              --查勘员代码
                     ,d.username                                              --查勘员姓名
                     ,d.comcode
                     ,b.accidentno
                from ch_zjc.clmbusi_prplaccidentcaserelated b     --事故案件关联信息表                
          inner join ch_zjc.clmbusi_prplaccidentcheck c              --事故查勘信息基本表
                  on b.accidentno = c.accidentno
          inner join ch_zjc.clmbusi_prpduser d
                  on c.checkercode = d.usercode
               where b.dml_type != 'D'
                 and c.dml_type != 'D'
                 and d.dml_type != 'D'
            ) t4
         on t1.registno = t4.registno             -- query_3(2)
         
 left join (   select b.registno
                 from ch_zjc.clmbusi_prplregist b                             
           inner join ch_zjc.clmbusi_prplaccidentcaserelated c    
                   on b.registno = c.registno
           inner join ch_zjc.clmbusi_prplaccidentcheck d          
                   on c.accidentno = d.accidentno
                where b.dml_type != 'D'
                  and c.dml_type != 'D'
                  and d.dml_type != 'D'
           ) t5 -- query_3(3) 
        on t1.registno = t5.registno

 left join ch_zjc.clmbusi_prplregist t6 -- query_4(1)
        on t1.registno = t6.registno
       and t6.dml_type != 'D'
 
 left join ch_zjc.clmbusi_prplaccidentinfo  t7 -- query_4(3) 
        on t4.accidentno = t7.accidentno
       and t7.isphonestraight != '1'
       and t7.dml_type != 'D'

     where t1.dml_type != 'D'
     group by t1.claimno;
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}


Shlog "INFO" "query_1-插入字段-立案号 单车撞人或双车及以上案件特殊处理 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

#装配QUERY到SP函数Shlog "INFO" "query_1-宽表-立案基本信息-宽表生成逻辑"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "TMP_CLAIM_CLAIMNO_BASE_INFO_INC.sh"   ${logfile}
Shlog "INFO" "宽表-立案基本信息-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


