#!/bin/bash
###############################################################################
#脚本名称:      TMP_CLAIM_PERSON_LOSS_APPROVAL_INC.sh
#脚本功能:      宽表-定损单信息(人)-宽表生成逻辑
#编写人  :      panwei(test)
#编写日期:      2021-02-01
#修改记录:
# sh TMP_CLAIM_PERSON_LOSS_APPROVAL_INC.sh -s 2021-02-01 -e 2021-01-31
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
table="${owner_1}.tmp_CLAIM_PERSON_LOSS_APPROVAL_inc"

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
select t1.lossapprovalid                                      as lossapprovalid                      
           ,max(t1.lossapprovalcode)                          as certa_usercode                      
           ,max(t2.username)                                  as certa_username                      
           ,max(t2.comcode)                                   as certa_comcode                      
           ,max(t2.mobile)                                    as certa_mobile                      
           ,max(t1.verifyflag)                                as verifyflag                      
           ,max(t1.verifyenddate)                             as verifyenddate                      
           ,max(t1.earlyendcaseflag)                          as early_end_case_ind                      
           ,max(prplclaimlossitems.registno)                  as registno                        
           ,max(t3.comcode)                                   as policy_comcode                      
           ,max(t4.personname)                                as injured_name                      
           ,max(t4.itemid)                                    as item_no                         
           ,max(t5.usercode)                                  as verify_emp_no                   
           ,max(t5.username)                                  as verify_emp_nm                   
           ,max(t5.comcode)                                   as verify_emp_org_cd               
           ,max(t5.mobile)                                    as verify_emp_phone                
           ,max(cast(t1.sumverifyloss as decimal(22,9)))      as sum_verify_amt                      
           ,max(cast(t1.sumlossapproval as decimal(22,9)))    as sum_loss_apprv_amt                      
           ,max(prplclaimlossitems.actuallicenseno)           as license_no                      
           ,max(cast(t9.sumverifyloss as decimal(22,9)))      as max_sum_verify_amt           
           ,max(cast(t8.maimedratio as string))               as maimed_rt                       
           ,max(t7.lossrate)                                  as loss_rt                         
           ,max(t7.veriamount)                                as verify_amt                      
           ,max(t7.maimedrate)                                as maimed_num                      
           ,max(case when t6.injuryname = '伤残' 
                 then '1'
                 else ''
             end)                                             as maimed_ind                      
           ,max(t7.veriamt_ind)                               as veriamt_ind                     
           ,max(t10.injury_dt_ind)                             as injury_dt_ind
                      
      from ch_zjc.clmbusi_prplpersonlossapproval t1                                                    
 left join ch_zjc.clmbusi_prpduser t2 --员工代码表    -- query_1                                                   
        on t1.lossapprovalcode = t2.usercode                                                           
       and t2.dml_type <> 'D'                                                                          
 left join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与涉案标的关联表  query_2                  
        on t1.itemid = prplclaimlossitems.itemid                                                       
       and prplclaimlossitems.dml_type <> 'D'                                                            
                                                                                                       
left join (                                                                                            
           select prplregist.comcode
                  ,prpllossapprovaldet.lossapprovalid           
             from ch_zjc.clmbusi_prpllossapprovaldet prpllossapprovaldet--定核损费用明细信息           
       inner join ch_zjc.clmbusi_prplregist prplregist--案件基本信息表
               on prpllossapprovaldet.registno = prplregist.registno
            where prpllossapprovaldet.dml_type <> 'D'
              and prplregist.dml_type <> 'D'
          group by  prplregist.comcode
                    ,prpllossapprovaldet.lossapprovalid    
          ) t3                                  -- query_3
       on t1.lossapprovalid = t3.lossapprovalid

left join (
            select prplperson.personname,prplperson.itemid
              from ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与涉案标的关联表               
        inner join ch_zjc.clmbusi_prplperson prplperson--理赔涉案人员基本表
                on prplclaimlossitems.itemid = prplperson.itemid
             where prplclaimlossitems.dml_type <> 'D'
               and prplperson.dml_type <> 'D'
          ) t4                                 --  query_4
        on t1.itemid =t4.itemid

left join  ch_zjc.clmbusi_prpduser  t5   -- query_5
       on  t1.verifycode = t5.usercode
      and  t5.dml_type <> 'D' 
       
left join ch_zjc.clmbusi_prplperson  t6   -- query_6
        on t1.itemid = t6.itemid 
       and t6.injuryname = '伤残'
       and t6.dml_type <> 'D'       
   
left join (
     --     select a.lossapprovalid
     --            ,cast(b.lossrate as string)             as lossrate
     --            ,cast(b.veriamount as decimal(22,9))    as veriamount
     --            ,b.maimedrate                           as maimedrate
     --            ,'1'                                    as veriamt_ind
     --         from ch_zjc.clmbusi_prplpersonlossapproval a
     --   inner join  (                 
     --               select  itemid --定损单id
     --                       ,lossrate
     --                       ,veriamount
     --                       ,split(feetypeformula, '×')[2] as maimedrate --伤残指数
     --                       ,'1' as veriamt_ind
     --                       ,row_number() over(partition by itemid order by split(feetypeformula, '×')[2] desc) rn --排序字段
     --                  from ch_zjc.clmbusi_prplpersonlossfee --理赔涉案人员标的损失明细信息
     --                 where feetypename = '残疾赔偿金'
     --                   and veriamount > 0 --核损金额
     --                   and dml_type <> 'D'
     --               ) b
     --       on a.itemid =  b.itemid        
     --      where b.rn = 1
     
        select b.itemid 
               ,b.lossrate         as lossrate
               ,b.veriamount       as veriamount
               ,b.maimedrate       as maimedrate
               ,'1' as veriamt_ind
          from (                     
                select  itemid --定损单id
                        ,lossrate
                        ,veriamount
                        ,split(feetypeformula, '×')[2] as maimedrate --伤残指数
                        
                        ,row_number() over(partition by itemid order by split(feetypeformula, '×')[2] desc) rn --排序字段
                   from ch_zjc.clmbusi_prplpersonlossfee --理赔涉案人员标的损失明细信息
                  where feetypename = '残疾赔偿金'
                    and veriamount > 0 --核损金额
                    and dml_type <> 'D'
                ) b   
       where b.rn = 1    
       ) t7   -- query_7   
      on t1.itemid =  t7.itemid
     
      
left join ch_zjc.clmbusi_prplpersonsituation t8 --理赔涉案人员标的基本情况信息表(主键:itemid)
       on t1.itemid =t8.itemid            -- query_8   

left join ( 

        select aa.lossapprovalid --定损单id
               ,aa.sumverifyloss --总核损金额
           from (select a.lossapprovalid --定损单id
                       ,a.sumverifyloss --总核损金额
                       ,row_number() over(partition by a.lossapprovalid order by a.sumverifyloss desc) rn --排序字段
                   from ch_zjc.clmbusi_prplpersonlossapprovaltrack a
                inner join ch_zzt_zhlp_dev.tmp_nbs_prplktmpersonresulttrack b
                        on a.lossapprovalid = b.channelnumber
                       
                  where a.sumverifyloss is not null
                    and a.dml_type <> 'D'
                    and a.inserttimeforhis >= b.inserttimeforhis               --理赔涉案人员标的定核损任务主表轨迹表
                    and lower(a.functype) in ('branchpersonlossverifyone', 'headpersonlossverifyone') --人伤分公司一级核损、人伤总公司一级核损
                --    and a.lossapprovalid in (select channelnumber from ch_zzt_zhlp_dev.tmp_nbs_prplktmpersonresulttrack b where a.inserttimeforhis >= b.inserttimeforhis)
                    ) aa
          where aa.rn = 1
          union 
          select aa.lossapprovalid --定损单id
               ,aa.sumverifyloss --总核损金额
           from (select a.lossapprovalid --定损单id
                       ,a.sumverifyloss --总核损金额
                       ,row_number() over(partition by a.lossapprovalid order by a.sumverifyloss desc) rn --排序字段
                   from ch_zjc.clmbusi_prplpersonlossapprovaltrack a --理赔涉案人员标的定核损任务主表轨迹表
                  inner join ch_zjc.clmbusi_t_edf_task c
                     on a.lossapprovalid = c.businesskey
                  inner join ch_zzt_zhlp_dev.tmp_nbs_prplktmpersonresulttrack b
                     on a.lossapprovalid = b.channelnumber
                    
                  where a.sumverifyloss is not null
                    and a.inserttimeforhis >= b.inserttimeforhis
                    and a.dml_type <> 'D'
                    and lower(a.functype) in ('branchpersonlossverifyone', 'headpersonlossverifyone') --人伤分公司一级核损、人伤总公司一级核损
                    and lower(c.taskcatalog) in ('personappendlossapproval')
                    --and a.lossapprovalid in (select b.channelnumber from ch_zzt_zhlp_dev.tmp_nbs_prplktmpersonresulttrack b where a.inserttimeforhis >= b.inserttimeforhis)
                    ) aa
          where aa.rn = 1
        ) t9
    on t1.lossapprovalid = t9.lossapprovalid

left join (select lossapprovalid
                  ,'1'  as injury_dt_ind
            from  ( select a.lossapprovalid --定损单id
                           ,row_number() over(partition by a.itemid order by a.verifyenddate desc) rn --排序字段
                      from (
                            select aa.itemid,aa.lossapprovalcode,aa.verifycode,aa.verifyenddate,aa.lossapprovalid --损失标的ID
                              from (select a.itemid --损失标的ID
                                           ,a.lossapprovalcode --定损人员代码
                                           ,a.verifycode --核损人代码
                                           ,a.verifyenddate --核损人代码
                                           ,a.lossapprovalid
                                      from (select itemid,lossapprovalcode,verifycode,verifyenddate,lossapprovalid
                                              from ch_zjc.clmbusi_prplpersonlossapproval
                                             where verifyflag in ('1', '3')
                                               and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                               and dml_type <> 'D'
                                            ) a
                                    inner join (select b.itemid
                                                          from (select itemid
                                                                  from ch_zjc.clmbusi_prplpersonlossapproval
                                                                 where verifyflag in ('1', '3')
                                                                   and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                                                   and dml_type <> 'D'
                                                                ) b
                                                      group by itemid
                                                        having count(itemid) > 1
                                                ) b 
                                            on a.itemid = b.itemid
                                --    where a.itemid in (select b.itemid
                                --                         from (select itemid
                                --                                 from ch_zjc.clmbusi_prplpersonlossapproval
                                --                                where verifyflag in ('1', '3')
                                --                                  and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                --                                  and dml_type <> 'D'
                                --                               ) b
                                --                     group by itemid
                                --                       having count(itemid) > 1
                                --                      )
                                    ) aa
                             where aa.lossapprovalcode <> aa.verifycode
                    union all
                       
                       select a.itemid,a.lossapprovalcode,a.verifycode,a.verifyenddate,a.lossapprovalid
                         from (select itemid,lossapprovalcode,verifycode,verifyenddate,lossapprovalid
                                 from ch_zjc.clmbusi_prplpersonlossapproval
                                where verifyflag in ('1', '3')
                                  and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                  and dml_type <> 'D'
                               ) a
                     inner join  (select b.itemid
                                             from (select itemid
                                                     from ch_zjc.clmbusi_prplpersonlossapproval
                                                    where verifyflag in ('1', '3')
                                                      and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                                      and dml_type <> 'D'
                                                   ) b
                                         group by itemid
                                           having count(itemid) = 1
                                  ) b
                              on a.itemid = b.itemid                                                              
                    --    where a.itemid in (select b.itemid
                    --                         from (select itemid
                    --                                 from ch_zjc.clmbusi_prplpersonlossapproval
                    --                                where verifyflag in ('1', '3')
                    --                                  and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                    --                                  and dml_type <> 'D'
                    --                               ) b
                    --                     group by itemid
                    --                       having count(itemid) = 1
                    --                       )
                         ) a
                  ) aa
           where aa.rn = 1
           ) t10 
       on t1.lossapprovalid = t10.lossapprovalid
    
where t1.dml_type <> 'D'
group by t1.lossapprovalid
;
"
#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数Shlog "INFO" "query_1-宽表-定损单信息(人)-宽表生成逻辑"   ${logfile}
Insert_Partition "${query_1}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "tmp_CLAIM_PERSON_LOSS_APPROVAL_inc.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(人)-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


