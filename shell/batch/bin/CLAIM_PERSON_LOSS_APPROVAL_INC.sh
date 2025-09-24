#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_PERSON_LOSS_APPROVAL.sh
#脚本功能:      宽表-定损单信息(人)-宽表生成逻辑
#编写人  :      panwei(test)
#编写日期:      2021-02-01
#修改记录:
# sh CLAIM_PERSON_LOSS_APPROVAL.sh -s 2021-02-01 -e 2021-01-31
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
part_zone_yesterday=${v_beg_date//-/}
currenttime=${v_end_date}

owner_1="ch_zzt_zhlp_dev"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
tmp_table="${owner_1}.TMP_NBS_PRPLKTMPERSONRESULTTRACK"
table_inc="${owner_1}.CLAIM_PERSON_LOSS_APPROVAL_INC"
table="${owner_1}.CLAIM_PERSON_LOSS_APPROVAL"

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

#当前最大送检金额
query_1="
select aa.trackid --主键
      ,aa.persontaskid --人伤核损任务taskid
      ,aa.customerclaimid --客户案件流水id
      ,aa.claimnumber --案件号
      ,aa.injuredcode --伤者code（对应itemid）
      ,aa.injuredname --伤者名称
      ,aa.channelnumber --通道号（定损单号）
      ,aa.step --处理环节（2：核损）
      ,aa.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
      ,aa.inputtime --输入日期
      ,aa.inserttimeforhis --插入时间
      ,aa.operatetimeforhis --更新时间
from (
select a.trackid --主键
      ,a.persontaskid --人伤核损任务taskid
      ,a.customerclaimid --客户案件流水id
      ,a.claimnumber --案件号
      ,a.injuredcode --伤者code（对应itemid）
      ,a.injuredname --伤者名称
      ,a.channelnumber --通道号（定损单号）
      ,a.step --处理环节（2：核损）
      ,a.checkresult --案件是否有风险，有风险则返回ture，无风险则返回false
      ,a.inputtime --输入日期
      ,a.inserttimeforhis --插入时间
      ,a.operatetimeforhis --更新时间
      ,row_number() over(partition by a.channelnumber order by a.operatetimeforhis asc) rn --排序字段,取每个定损单最早触碰凯泰铭记录
    from ch_zjc.clmbusi_prplktmpersonresulttrack a --人伤凯泰铭检测结果轨迹信息
    where a.checkresult = 'true'
      and a.channelnumber is not null
      and a.channelnumber <> ''
      and a.dml_type <> 'D'
) aa
where aa.rn = 1

"

query_2="
insert overwrite table ${table_inc} partition(part_zone = '${part_zone}')
select  t1.lossapprovalid                                                                as lossapprovalid
                  ,t1.lossapprovalcode                                                   as certa_usercode
                  ,t2.certa_username                                                     as certa_username
                  ,t2.certa_comcode                                                      as certa_comcode
                  ,t2.certa_mobile                                                       as certa_mobile
                  ,t2.verifyflag                                                         as verifyflag
                  ,t2.verifyenddate                                                      as verifyenddate
                  ,t2.early_end_case_ind                                                 as early_end_case_ind
                  ,t3.registno                                                           as registno
                  ,t4.policy_comcode                                                     as policy_comcode
                  ,t5.injured_name                                                       as injured_name
                  ,t5.item_no                                                            as item_no
                  ,t6.verify_emp_no                                                      as verify_emp_no
                  ,t6.verify_emp_nm                                                      as verify_emp_nm
                  ,t6.verify_emp_org_cd                                                  as verify_emp_org_cd
                  ,t6.verify_emp_phone                                                   as verify_emp_phone
                  ,nvl(t2.sum_verify_amt,0)                                              as sum_verify_amt
                  ,nvl(t2.sum_loss_apprv_amt,0)                                          as sum_loss_apprv_amt
                  ,t3.license_no                                                         as license_no
                  ,nvl(t10.max_sum_verify_amt,0)                                         as max_sum_verify_amt
                  ,cast(t9.maimed_rt as string)                                          as maimed_rt
                  ,cast(t8.loss_rt as string)                                            as loss_rt
                  ,nvl(t8.verify_amt,0)                                                  as verify_amt
                  ,t8.maimed_num                                                         as maimed_num
                  ,t7.maimed_ind                                                         as maimed_ind
                  ,t8.veriamt_ind                                                        as veriamt_ind
                  ,t11.injury_dt_ind                                                     as injury_dt_ind
                  ,'I'                                                                   as etl_stat_cd
                  ,''                                                                    as etl_sys_cd
                  ,'CLAIM_PERSON_LOSS_APPROVAL.sh'                                       as etl_job
                  ,'prplpersonlossapproval,prplclaimlossitems,prplregist'                as etl_src
                  ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as etl_inst_dttm
                  ,date_format(current_timestamp,'yyyy-MM-dd HH:mm:ss')                  as etl_upd_dttm

            from ch_zjc.clmbusi_prplpersonlossapproval t1
         
       left join (select prplpersonlossapproval.lossapprovalid     as lossapprovalid
                         ,prplpersonlossapproval.lossapprovalcode   as certa_usercode
                         ,prpduser.username                         as certa_username
                         ,prpduser.comcode                          as certa_comcode
                         ,prpduser.mobile                           as certa_mobile
                         ,prplpersonlossapproval.verifyflag         as verifyflag
                         ,prplpersonlossapproval.verifyenddate      as verifyenddate
                         ,prplpersonlossapproval.earlyendcaseflag   as early_end_case_ind                        
                         ,cast(sumverifyloss as decimal(22,9))      as sum_verify_amt
                         ,cast(sumlossapproval as decimal(22,9))    as sum_loss_apprv_amt                         
                         ,0                                         as max_sum_verify_amt                      
                         ,0                                         as verify_amt                        
                    from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval --人伤定核损任务主表
              inner join ch_zjc.clmbusi_prpduser prpduser--员工代码表
                      on prplpersonlossapproval.lossapprovalcode = prpduser.usercode
                   where prplpersonlossapproval.dml_type <> 'D'
                     and prpduser.dml_type <> 'D'
                 ) t2
              on t1.lossapprovalid = t2.lossapprovalid

       left join (select prplpersonlossapproval.lossapprovalid as lossapprovalid                        
                         ,prplclaimlossitems.registno           as registno                       
                         ,0                                     as sum_verify_amt
                         ,0                                     as sum_loss_apprv_amt
                         ,prplclaimlossitems.actuallicenseno    as license_no
                         ,0                                     as max_sum_verify_amt                       
                         ,0                                     as verify_amt                        
                    from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval--人伤定核损任务主表
              inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与涉案标的关联表
                      on prplpersonlossapproval.itemid = prplclaimlossitems.itemid
                   where prplpersonlossapproval.dml_type <> 'D'
                     and prplclaimlossitems.dml_type <> 'D'
                    
                  ) t3
            on t1.lossapprovalid = t3.lossapprovalid

      left join (select prplpersonlossapproval.lossapprovalid as lossapprovalid
                        ,prplregist.comcode                    as policy_comcode                        
                        ,0                                     as sum_verify_amt
                        ,0                                     as sum_loss_apprv_amt                       
                        ,0                                     as max_sum_verify_amt                        
                        ,0                                     as verify_amt                        
                   from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval--人伤定核损任务主表
             inner join ch_zjc.clmbusi_prpllossapprovaldet prpllossapprovaldet--定核损费用明细信息
                     on prplpersonlossapproval.lossapprovalid = prpllossapprovaldet.lossapprovalid
             inner join ch_zjc.clmbusi_prplregist prplregist--案件基本信息表
                     on prpllossapprovaldet.registno = prplregist.registno
                  where prplpersonlossapproval.dml_type <> 'D'
                    and prpllossapprovaldet.dml_type <> 'D'
                    and prplregist.dml_type <> 'D'
                 group by prplpersonlossapproval.lossapprovalid 
                          ,prplregist.comcode                    
                    
                 ) t4 
            on  t1.lossapprovalid = t4.lossapprovalid

        left join (select prplpersonlossapproval.lossapprovalid as lossapprovalid                       
                          ,prplperson.personname                 as injured_name
                          ,prplperson.itemid                     as item_no                      
                          ,0                                     as sum_verify_amt
                          ,0                                     as sum_loss_apprv_amt                         
                          ,0                                     as max_sum_verify_amt                       
                          ,0                                     as verify_amt
                     from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval--人伤定核损任务主表
                    inner join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems--案件与涉案标的关联表
                       on prplpersonlossapproval.itemid = prplclaimlossitems.itemid
                    inner join ch_zjc.clmbusi_prplperson prplperson--理赔涉案人员基本表
                       on prplclaimlossitems.itemid = prplperson.itemid
                    where prplpersonlossapproval.dml_type <> 'D'
                      and prplclaimlossitems.dml_type <> 'D'
                      and prplperson.dml_type <> 'D'
                   ) t5 
                on t1.lossapprovalid = t5.lossapprovalid

         left join ( select prplpersonlossapproval.lossapprovalid as lossapprovalid                           
                            ,prpduser.usercode                     as verify_emp_no
                            ,prpduser.username                     as verify_emp_nm
                            ,prpduser.comcode                      as verify_emp_org_cd
                            ,prpduser.mobile                       as verify_emp_phone
                            ,0                                     as sum_verify_amt
                            ,0                                     as sum_loss_apprv_amt                           
                            ,0                                     as max_sum_verify_amt                            
                            ,0                                     as verify_amt                          
                      from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
                     inner join ch_zjc.clmbusi_prpduser prpduser
                        on prplpersonlossapproval.verifycode = prpduser.usercode
                     where prplpersonlossapproval.dml_type <> 'D'
                       and prpduser.dml_type <> 'D'
                    ) t6
               on t1.lossapprovalid = t6.lossapprovalid

            left join (select prplpersonlossapproval.lossapprovalid as lossapprovalid                          
                              ,0                                     as sum_verify_amt
                              ,0                                     as sum_loss_apprv_amt                            
                              ,0                                     as max_sum_verify_amt                            
                              ,0                                     as verify_amt                            
                              ,'1'                                   as maimed_ind                              
                        from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
                       inner join ch_zjc.clmbusi_prplperson prplperson
                          on prplpersonlossapproval.itemid = prplperson.itemid
                        where prplperson.injuryname = '伤残'
                          and prplperson.dml_type <> 'D'
                          and prplpersonlossapproval.dml_type <> 'D'
                       ) t7 
                   on t1.lossapprovalid = t7.lossapprovalid

           left join (select prplpersonlossapproval.lossapprovalid as lossapprovalid                            
                             ,0                                    as sum_verify_amt
                             ,0                                    as sum_loss_apprv_amt                            
                             ,0                                    as max_sum_verify_amt                             
                             ,cast(lossrate as string)             as loss_rt
                             ,cast(veriamount as decimal(22,9))    as verify_amt
                             ,maimedrate                           as maimed_num                             
                             ,'1'                                  as veriamt_ind
                      from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
                      inner join
                      (select  itemid --定损单id
                                    ,lossrate
                                    ,veriamount
                                    ,split(feetypeformula, '×')[2] as maimedrate --伤残指数
                                    ,row_number() over(partition by itemid order by split(feetypeformula, '×')[2] desc) rn --排序字段
                                from ch_zjc.clmbusi_prplpersonlossfee --理赔涉案人员标的损失明细信息
                               where feetypename = '残疾赔偿金'
                                 and veriamount > 0 --核损金额
                                 and dml_type <> 'D') prplpersonlossfee
                      on prplpersonlossapproval.itemid =  prplpersonlossfee.itemid
                      where prplpersonlossfee.rn = 1
                    
                      ) t8 
               on t1.lossapprovalid = t8.lossapprovalid
 
        left join ( select prplpersonlossapproval.lossapprovalid            as lossapprovalid                         
                           ,0                                               as sum_verify_amt
                           ,0                                               as sum_loss_apprv_amt                       
                           ,0                                               as max_sum_verify_amt
                           ,cast(prplpersonsituation.maimedratio as string) as maimed_rt                          
                           ,0                                               as verify_amt                         
                      from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
                 inner join ch_zjc.clmbusi_prplpersonsituation prplpersonsituation --理赔涉案人员标的基本情况信息表(主键:itemid)
                    on prplpersonlossapproval.itemid = prplpersonsituation.itemid
        
                   ) t9 
              on t1.lossapprovalid = t9.lossapprovalid
              
        left join (select prplpersonlossapproval.lossapprovalid      as lossapprovalid                        
                          ,0                                         as sum_verify_amt
                          ,0                                         as sum_loss_apprv_amt                         
                          ,cast(aaa.sumverifyloss as decimal(22,9))  as max_sum_verify_amt                         
                          ,0                                         as verify_amt                          
                    from ch_zjc.clmbusi_prplpersonlossapproval prplpersonlossapproval
                     inner join(select aa.lossapprovalid --定损单id
                                       ,aa.sumverifyloss --总核损金额
                                  from (select a.lossapprovalid --定损单id
                                               ,a.sumverifyloss --总核损金额
                                               ,row_number() over(partition by a.lossapprovalid order by a.sumverifyloss desc) rn --排序字段
                                          from ch_zjc.clmbusi_prplpersonlossapprovaltrack a --理赔涉案人员标的定核损任务主表轨迹表
                                         where a.sumverifyloss is not null
                                           and a.dml_type <> 'D'
                                           and lower(a.functype) in ('branchpersonlossverifyone', 'headpersonlossverifyone') --人伤分公司一级核损、人伤总公司一级核损
                                           and a.lossapprovalid in (select channelnumber from ${tmp_table} b where a.inserttimeforhis >= b.inserttimeforhis)) aa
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
                                         where a.sumverifyloss is not null
                                           and a.dml_type <> 'D'
                                           and lower(a.functype) in ('branchpersonlossverifyone', 'headpersonlossverifyone') --人伤分公司一级核损、人伤总公司一级核损
                                           and lower(c.taskcatalog) in ('personappendlossapproval')
                                           and a.lossapprovalid in (select b.channelnumber from ${tmp_table} b where a.inserttimeforhis >= b.inserttimeforhis)) aa
                                where aa.rn = 1
                     ) aaa
                        on prplpersonlossapproval.lossapprovalid = aaa.lossapprovalid
                   ) t10
             on t1.lossapprovalid = t10.lossapprovalid

        left join (select aa.lossapprovalid  as lossapprovalid
                          ,0                 as sum_verify_amt
                          ,0                 as sum_loss_apprv_amt      
                          ,0                 as max_sum_verify_amt       
                          ,0                 as verify_amt
                          ,'1'               as injury_dt_ind
                     from (select a.lossapprovalid --定损单id
                                  ,row_number() over(partition by a.itemid order by a.verifyenddate desc) rn --排序字段
                             from (
                                   select aa.itemid
                                          ,aa.lossapprovalcode
                                          ,aa.verifycode
                                          ,aa.verifyenddate
                                          ,aa.lossapprovalid --损失标的ID
                                    from (select a.itemid --损失标的ID
                                                 ,a.lossapprovalcode --定损人员代码
                                                 ,a.verifycode --核损人代码
                                                 ,a.verifyenddate --核损人代码
                                                 ,a.lossapprovalid
                                            from (select itemid
                                                         ,lossapprovalcode
                                                         ,verifycode
                                                         ,verifyenddate
                                                         ,lossapprovalid
                                                    from ch_zjc.clmbusi_prplpersonlossapproval
                                                   where verifyflag in ('1', '3')
                                                     and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                                     and dml_type <> 'D'
                                                 ) a
                                           where a.itemid in (select b.itemid
                                                                from (select itemid
                                                                        from ch_zjc.clmbusi_prplpersonlossapproval
                                                                       where verifyflag in ('1', '3')
                                                                         and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                                                         and dml_type <> 'D'
                                                                     ) b
                                                              group by itemid
                                                              having count(itemid) > 1
                                                             )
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
                                   where a.itemid in (select b.itemid
                                                        from (select itemid
                                                                from ch_zjc.clmbusi_prplpersonlossapproval
                                                                where verifyflag in ('1', '3')
                                                                  and (earlyendcaseflag = '0' or earlyendcaseflag = '')
                                                                  and dml_type <> 'D'
                                                              ) b
                                                       group by itemid
                                                       having count(itemid) = 1
                                                     )
                                   ) a
                            ) aa
                       where aa.rn = 1
                   ) t11
             on t1.lossapprovalid = t11.lossapprovalid
          where t1.dml_type <> 'D'
            and to_date(t1.operatetimeforhis) = date_sub('${currenttime}',1) or 'all' = '${ACTION}'   
;
"
query_3="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}')
select  a.lossapprovalid
       ,a.certa_usercode
       ,a.certa_username
       ,a.certa_comcode
       ,a.certa_mobile
       ,a.verifyflag
       ,a.verifyenddate
       ,a.early_end_case_ind
       ,a.registno
       ,a.policy_comcode
       ,a.injured_name
       ,a.item_no
       ,a.verify_emp_no
       ,a.verify_emp_nm
       ,a.verify_emp_org_cd
       ,a.verify_emp_phone
       ,a.sum_verify_amt
       ,a.sum_loss_apprv_amt
       ,a.license_no
       ,a.max_sum_verify_amt
       ,a.maimed_rt
       ,a.loss_rt
       ,a.verify_amt
       ,a.maimed_num
       ,a.maimed_ind
       ,a.veriamt_ind
       ,a.injury_dt_ind
       ,a.etl_stat_cd
       ,a.etl_sys_cd
       ,a.etl_job
       ,a.etl_src
       ,a.etl_inst_dttm
       ,a.etl_upd_dttm

from ${table} a
  left join (
  select  a.lossapprovalid
       ,a.certa_usercode
       ,a.certa_username
       ,a.certa_comcode
       ,a.certa_mobile
       ,a.verifyflag
       ,a.verifyenddate
       ,a.early_end_case_ind
       ,a.registno
       ,a.policy_comcode
       ,a.injured_name
       ,a.item_no
       ,a.verify_emp_no
       ,a.verify_emp_nm
       ,a.verify_emp_org_cd
       ,a.verify_emp_phone
       ,a.sum_verify_amt
       ,a.sum_loss_apprv_amt
       ,a.license_no
       ,a.max_sum_verify_amt
       ,a.maimed_rt
       ,a.loss_rt
       ,a.verify_amt
       ,a.maimed_num
       ,a.maimed_ind
       ,a.veriamt_ind
       ,a.injury_dt_ind
       ,a.etl_stat_cd
       ,a.etl_sys_cd
       ,a.etl_job
       ,a.etl_src
       ,a.etl_inst_dttm
       ,a.etl_upd_dttm
  from ${table_inc} a where part_zone = '${part_zone}'
  ) b
   on a.lossapprovalid = b.lossapprovalid
 where a.part_zone = '${part_zone_yesterday}' and b.lossapprovalid is null
union all
  select  a.lossapprovalid
          ,a.certa_usercode
          ,a.certa_username
          ,a.certa_comcode
          ,a.certa_mobile
          ,a.verifyflag
          ,a.verifyenddate
          ,a.early_end_case_ind
          ,a.registno
          ,a.policy_comcode
          ,a.injured_name
          ,a.item_no
          ,a.verify_emp_no
          ,a.verify_emp_nm
          ,a.verify_emp_org_cd
          ,a.verify_emp_phone
          ,a.sum_verify_amt
          ,a.sum_loss_apprv_amt
          ,a.license_no
          ,a.max_sum_verify_amt
          ,a.maimed_rt
          ,a.loss_rt
          ,a.verify_amt
          ,a.maimed_num
          ,a.maimed_ind
          ,a.veriamt_ind
          ,a.injury_dt_ind
          ,a.etl_stat_cd
          ,a.etl_sys_cd
          ,a.etl_job
          ,a.etl_src
          ,a.etl_inst_dttm
          ,a.etl_upd_dttm
  from ${table_inc} a  where part_zone = '${part_zone}'



"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#生成临时表
Shlog "INFO" "query_1-生成当前最大送检金额数据 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${tmp_table}" "${logfile}" "${source_para}"


#装配QUERY到SP函数Shlog "INFO" "query_2-宽表-定损单信息(人)-增量表生成逻辑"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table}" "${source_para}"


Shlog "INFO" "query_3-宽表-定损单信息(人) 数据融合到全量表"   ${logfile}
Insert_Partition "${query_3}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_PROP_LOSS_APPROVAL.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(人)-宽表生成逻辑"  ${logfile}


Shlog "INFO" "CLAIM_PERSON_LOSS_APPROVAL_INC.sh"   ${logfile}
Shlog "INFO" "宽表-定损单信息(人)-宽表生成逻辑"   ${logfile}

Refresh_Table "${owner_1}" "${table}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


