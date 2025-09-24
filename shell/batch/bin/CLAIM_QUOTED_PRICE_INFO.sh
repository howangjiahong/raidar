
#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_REGIST_BASE_INFO.sh
#脚本功能:      宽表-案件基本信息-宽表生成逻辑
#编写人  :      hebinfeng
#编写日期:      2020-09-21
#修改记录:      2021-02-01  base_info 脚本改造 1、CLAIM_REGIST_BASE_INFO 新增字段 2、新增临时表
# sh CLAIM_REGIST_BASE_INFO.sh -s 2021-02-07 -e 2021-02-08 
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
owner_2="ch_zyy_zhlp_dev"


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table_tmp_1="${owner_1}.tmp_claim_regist_base_info_1"
table_tmp_2="${owner_1}.tmp_claim_regist_base_info_2"
table_tmp_3="${owner_1}.tmp_claim_regist_base_info_3"
table_tmp_4="${owner_1}.tmp_claim_regist_base_info_4"
table_tmp_5="${owner_1}.tmp_claim_regist_base_info_5"
table_tmp_6="${owner_1}.tmp_claim_regist_base_info_6"
table_tmp_7="${owner_1}.tmp_claim_regist_base_info_7"
table_tmp_8="${owner_1}.tmp_claim_regist_base_info_8"
table_tmp_9="${owner_1}.tmp_claim_regist_base_info_9"
table_tmp_10="${owner_2}.tmp_lm_fanqizha_prplclaim"
# 插入临时表(风险审核一般调查数据) 
table_tmp_11="${owner_1}.tmp_claim_regist_base_info_10"
# 插入临时表(发起风险审核基础数据)
table_tmp_12="${owner_1}.tmp_claim_regist_base_info_11"
table_tmp_13="${owner_1}.tmp_claim_regist_base_info_12"
# 2021-02-01 新增临时表
table_tmp_19="${owner_1}.tmp_claim_regist_base_info_19"
table_tmp_20="${owner_1}.tmp_claim_regist_base_info_20"
table_tmp_21="${owner_1}.tmp_claim_regist_base_info_21"
table_tmp_22="${owner_1}.tmp_claim_regist_base_info_22"

table="${owner_1}.claim_regist_base_info"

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

#提取整案数据 到临时中间表  table_tmp_10   ${owner_2}.tmp_lm_fanqizha_prplclaim
#到临时中间表  table_tmp_7   ${owner_1}.tmp_claim_regist_base_info_7
#到临时中间表  table_tmp_3   ${owner_1}.tmp_claim_regist_base_info_3
#query_1="
#insert overwrite table ${owner_2}.tmp_lm_fanqizha_prplclaim
#select b.* from ch_zjc.clmbusi_prplclaim b  left join
#(select distinct (registno) as registno  from ch_zjc.clmbusi_prplclaim 
#     where casetype not in ('0','1','2','3') or recancelflag is not null or casetype is null) c
#   on b.registno = c.registno
#   where c.registno is null;
#   
#insert overwrite table ${owner_1}.tmp_claim_regist_base_info_7
#select 
#     a.registno                                                               as registno  -- '案件号'
#    ,case when concat_ws('',collect_set(nvl(endcasedate,'null_flag'))) like '%null_flag%' then '0'
#             else '1'
#     end                                                                      as end_type  -- '结案状态'
#    ,count(1)                                                                 as num       --'结案日期'
#from ch_zjc.clmbusi_prplclaim a
#where a.dml_type != 'D'
#group by a.registno;
#
#insert overwrite table ${owner_1}.tmp_claim_regist_base_info_3
#select 
#     a.registno
#    ,a.end_type
#    ,count(1) as num
#from
#(
#    select 
#        registno                                                               as registno  -- '案件号'
#        ,case when nvl(endcasedate,'') = '' then '0'
#                else '1'
#        end                                                                      as end_type  -- '结案状态'
#    from ch_zjc.clmbusi_prplclaim 
#    where dml_type != 'D'
#)a
#group by a.registno,a.end_type
#"

# 插入字段-案件号  查勘_反欺诈规则  查勘触发反欺诈次数 查勘触发反欺诈规则状态1 查勘_反欺诈触发时间 到临时表
# 插入字段-案件号 查勘人 查勘人姓名 查勘人机构 查勘时间 车牌号 到临时表
# 插入字段-案件号 是否发起一般调查+SIU调查 到临时表
# 插入字段-案件号 欺诈标记+SIU调查 到临时表
# table_tmp_1   ${owner_1}.tmp_claim_regist_base_info_1
query_4="
select 
     a.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,substr(concat_ws('/',collect_set(a.rulename)), 0, 2000)            as check_af_rulename   -- '查勘_反欺诈规则-5使用 \ 进行拼接'
    ,count(1)                                 as check_af_num                     
    ,max(a.operatetimeforhis)                 as check_af_operate_time            
    ,case    when count(1) > 0 then '1'
             else '0'
     end                                      as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename          
    ,''                                       as certa_frand_rl_money          
    ,''                                       as first_compensate_date         
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                   
    ,''                                       as etl_sys_cd                    
    ,''                                       as etl_job                       
    ,''                                       as etl_src                       
    ,''                                       as etl_inst_dttm                 
    ,''                                       as etl_upd_dttm                  
from ch_zjc.clmbusi_prplriskrespruleinfo a
where a.nodetype = 'check'
    and a.dml_type != 'D'
group by a.registno

union all 

select 
     b.registno                               as registno                      
    ,''                                       as endcasedate                   
    ,''                                       as claim_type                    
    ,''                                       as endcase_cnt                   
    ,''                                       as endcase_money                 
    ,''                                       as endcase_status                
    ,''                                       as check_af_rulename             
    ,''                                       as check_af_num                  
    ,''                                       as check_af_operate_time         
    ,''                                       as check_af_sign                 
    ,a.checkercode                            as checkercode                   
    ,d.username                               as checkusername                 
    ,d.comcode                                as check_comcode                 
    ,a.checkdate                              as checkdate                     
    ,b.licenseno                              as licenseno                     
    ,concat(date_format(c.damagestartdate,'yyyy-MM-dd'),' ',c.damagestarthour)
                                              as damage_time                   
    ,''                                       as gen_siu_flag                  
    ,''                                       as gen_siu_time                  
    ,''                                       as check_fraud_time              
    ,''                                       as check_fraud_flag              
    ,''                                       as rejected_flag                 
    ,''                                       as check_frand_rulename          
    ,''                                       as check_frand_rl_money          
    ,''                                       as recancelflag                  
    ,''                                       as scalper_score_810             
    ,''                                       as scalper_score_70              
    ,''                                       as scalper_time_810              
    ,''                                       as scalper_time_70               
    ,''                                       as scalper_rulename_70           
    ,''                                       as reduce_comp_no                
    ,''                                       as reduce_comp_result            
    ,''                                       as reduce_comp_audit_time        
    ,''                                       as reduce_comp_audit_usercode    
    ,''                                       as reduce_comp_money             
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime        
    ,''                                       as check_schedule_phone_straight 
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                
    ,''                                       as check_submit_app              
    ,''                                       as isdoautocompensate            
    ,''                                       as allcollecttime                
    ,''                                       as certa_af_rulename             
    ,''                                       as certa_af_num                  
    ,''                                       as certa_af_sign                 
    ,''                                       as certa_af_operate_time         
    ,''                                       as certa_usercode                
    ,''                                       as certa_username                
    ,''                                       as certa_comcode                 
    ,''                                       as certa_date                    
    ,''                                       as certa_fraud_time              
    ,''                                       as certa_fraud_flag              
    ,''                                       as certa_frand_rulename          
    ,''                                       as certa_frand_rl_money          
    ,''                                       as first_compensate_date         
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                   
    ,''                                       as etl_sys_cd                    
    ,''                                       as etl_job                       
    ,''                                       as etl_src                       
    ,''                                       as etl_inst_dttm                 
    ,''                                       as etl_upd_dttm                  
from ch_zjc.clmbusi_prplaccidentcheck a                                        
inner join ch_zjc.clmbusi_prplaccidentcaserelated b                                  
    on a.accidentno = b.accidentno
inner join ch_zjc.clmbusi_prplaccidentinfo c                                   
    on b.accidentno = c.accidentno
inner join ch_zjc.clmbusi_prpduser d                                           
    on a.checkercode = d.usercode
where a.dml_type != 'D'
    and b.dml_type != 'D'
    and c.dml_type != 'D'
    and d.dml_type != 'D'

union all 

select 
     a.registno                               as registno                      
    ,''                                       as endcasedate                   
    ,''                                       as claim_type                    
    ,''                                       as endcase_cnt                   
    ,''                                       as endcase_money                 
    ,''                                       as endcase_status                
    ,''                                       as check_af_rulename             
    ,''                                       as check_af_num                  
    ,''                                       as check_af_operate_time         
    ,''                                       as check_af_sign                 
    ,''                                       as checkercode                   
    ,''                                       as checkusername                 
    ,''                                       as check_comcode                 
    ,''                                       as checkdate                     
    ,''                                       as licenseno                     
    ,''                                       as damage_time                   
    ,'1'                                      as gen_siu_flag                  
    ,a.operatetimeforhis                      as gen_siu_time                  
    ,''                                       as check_fraud_time              
    ,''                                       as check_fraud_flag              
    ,''                                       as rejected_flag                 
    ,''                                       as check_frand_rulename          
    ,''                                       as check_frand_rl_money          
    ,''                                       as recancelflag                  
    ,''                                       as scalper_score_810             
    ,''                                       as scalper_score_70              
    ,''                                       as scalper_time_810              
    ,''                                       as scalper_time_70               
    ,''                                       as scalper_rulename_70           
    ,''                                       as reduce_comp_no                
    ,''                                       as reduce_comp_result            
    ,''                                       as reduce_comp_audit_time        
    ,''                                       as reduce_comp_audit_usercode    
    ,''                                       as reduce_comp_money             
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime        
    ,''                                       as check_schedule_phone_straight 
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                
    ,''                                       as check_submit_app              
    ,''                                       as isdoautocompensate            
    ,''                                       as allcollecttime                
    ,''                                       as certa_af_rulename             
    ,''                                       as certa_af_num                  
    ,''                                       as certa_af_sign                 
    ,''                                       as certa_af_operate_time         
    ,''                                       as certa_usercode                
    ,''                                       as certa_username                
    ,''                                       as certa_comcode                 
    ,''                                       as certa_date                    
    ,''                                       as certa_fraud_time              
    ,''                                       as certa_fraud_flag              
    ,''                                       as certa_frand_rulename          
    ,''                                       as certa_frand_rl_money          
    ,''                                       as first_compensate_date         
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                   
    ,''                                       as etl_sys_cd                    
    ,''                                       as etl_job                       
    ,''                                       as etl_src                       
    ,''                                       as etl_inst_dttm                 
    ,''                                       as etl_upd_dttm                  
from ch_zjc.clmbusi_prplcaseguidancevrify a                                    
where a.dml_type != 'D'
    and a.issubmitsurvey in ('1', '2')
    and a.dutytrackhandlcode is not null 

union all 

select 
     a.registno                               as registno                      
    ,''                                       as endcasedate                   
    ,''                                       as claim_type                    
    ,''                                       as endcase_cnt                   
    ,''                                       as endcase_money                 
    ,''                                       as endcase_status                
    ,''                                       as check_af_rulename             
    ,''                                       as check_af_num                  
    ,''                                       as check_af_operate_time         
    ,''                                       as check_af_sign                 
    ,''                                       as checkercode                   
    ,''                                       as checkusername                 
    ,''                                       as check_comcode                 
    ,''                                       as checkdate                     
    ,''                                       as licenseno                     
    ,''                                       as damage_time                   
    ,''                                       as gen_siu_flag                  
    ,''                                       as gen_siu_time                  
    ,max(a.operatetimeforhis)                 as check_fraud_time              
    ,'1'                                      as check_fraud_flag              
    ,''                                       as rejected_flag                 
    ,substr(concat_ws('/',collect_set(b.rulename)), 0, 2000)         as check_frand_rulename -- '欺诈规则描述'
    ,max(a.fraudrecovermoney)                 as check_frand_rl_money          
    ,''                                       as recancelflag                  
    ,''                                       as scalper_score_810             
    ,''                                       as scalper_score_70              
    ,''                                       as scalper_time_810              
    ,''                                       as scalper_time_70               
    ,''                                       as scalper_rulename_70           
    ,''                                       as reduce_comp_no                
    ,''                                       as reduce_comp_result            
    ,''                                       as reduce_comp_audit_time        
    ,''                                       as reduce_comp_audit_usercode    
    ,''                                       as reduce_comp_money             
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime        
    ,''                                       as check_schedule_phone_straight 
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                
    ,''                                       as check_submit_app              
    ,''                                       as isdoautocompensate            
    ,''                                       as allcollecttime                
    ,''                                       as certa_af_rulename             
    ,''                                       as certa_af_num                  
    ,''                                       as certa_af_sign                 
    ,''                                       as certa_af_operate_time         
    ,''                                       as certa_usercode                
    ,''                                       as certa_username                
    ,''                                       as certa_comcode                 
    ,''                                       as certa_date                    
    ,''                                       as certa_fraud_time              
    ,''                                       as certa_fraud_flag              
    ,''                                       as certa_frand_rulename          
    ,''                                       as certa_frand_rl_money          
    ,''                                       as first_compensate_date         
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                   
    ,''                                       as etl_sys_cd                    
    ,''                                       as etl_job                       
    ,''                                       as etl_src                       
    ,''                                       as etl_inst_dttm                 
    ,''                                       as etl_upd_dttm                  
from (select 
         registno --报案号
        ,caseflag
        ,operatetimeforhis
        ,fraudrecovermoney     --欺诈挽回金额
        ,row_number() over(partition by registno order by operatetimeforhis desc) rn
    from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
   where dml_type<>'D') a          --理赔反欺诈风险标识主表 
inner join ch_zjc.clmbusi_prplriskrespruleinfo b --反欺诈风险结果规则信息表 
    on b.registno = a.registno
where caseflag in ('1', '2')    --1欺诈,2疑似欺诈
    and b.nodetype = 'check' --查勘 
    and b.dml_type <> 'D'
    and a.rn = 1
group by a.registno

"

# 插入字段-案件号 拒赔标记 到临时表
# 插入字段-案件号 找到那些案件发生过重开 到临时表
# 插入字段-案件号 反嫁接风险数据模型评分>810 到临时表
# 插入字段-案件号 反嫁接规则集评分>70 到临时表
# table_tmp_1   ${owner_1}.tmp_claim_regist_base_info_1
query_5="
with tmp_lm_fanqizha_prplclaim as (
select b.* from ch_zjc.clmbusi_prplclaim b  left join
(select distinct (registno) as registno  from ch_zjc.clmbusi_prplclaim 
     where casetype not in ('0','1','2','3') or recancelflag is not null or casetype is null) c
   on b.registno = c.registno
   where c.registno is null
)
select 
     a.registno                               as registno                      
    ,''                                       as endcasedate                   
    ,''                                       as claim_type                    
    ,''                                       as endcase_cnt                   
    ,''                                       as endcase_money                 
    ,''                                       as endcase_status                
    ,''                                       as check_af_rulename             
    ,''                                       as check_af_num                  
    ,''                                       as check_af_operate_time         
    ,''                                       as check_af_sign                 
    ,''                                       as checkercode                   
    ,''                                       as checkusername                 
    ,''                                       as check_comcode                 
    ,''                                       as checkdate                     
    ,''                                       as licenseno                     
    ,''                                       as damage_time                   
    ,''                                       as gen_siu_flag                  
    ,''                                       as gen_siu_time                  
    ,''                                       as check_fraud_time              
    ,''                                       as check_fraud_flag              
    ,'1'                                      as rejected_flag                 
    ,''                                       as check_frand_rulename          
    ,''                                       as check_frand_rl_money          
    ,''                                       as recancelflag                  
    ,''                                       as scalper_score_810             
    ,''                                       as scalper_score_70              
    ,''                                       as scalper_time_810              
    ,''                                       as scalper_time_70               
    ,''                                       as scalper_rulename_70           
    ,''                                       as reduce_comp_no                
    ,''                                       as reduce_comp_result            
    ,''                                       as reduce_comp_audit_time        
    ,''                                       as reduce_comp_audit_usercode    
    ,''                                       as reduce_comp_money             
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime        
    ,''                                       as check_schedule_phone_straight 
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                
    ,''                                       as check_submit_app              
    ,''                                       as isdoautocompensate            
    ,''                                       as allcollecttime                
    ,''                                       as certa_af_rulename             
    ,''                                       as certa_af_num                  
    ,''                                       as certa_af_sign                 
    ,''                                       as certa_af_operate_time         
    ,''                                       as certa_usercode                
    ,''                                       as certa_username                
    ,''                                       as certa_comcode                 
    ,''                                       as certa_date                    
    ,''                                       as certa_fraud_time              
    ,''                                       as certa_fraud_flag              
    ,''                                       as certa_frand_rulename          
    ,''                                       as certa_frand_rl_money          
    ,''                                       as first_compensate_date         
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                   
    ,''                                       as etl_sys_cd                    
    ,''                                       as etl_job                       
    ,''                                       as etl_src                       
    ,''                                       as etl_inst_dttm                 
    ,''                                       as etl_upd_dttm                     --'数据更新时间'
from (select t.registno,t.endcasedate,t.recancelflag,t.casetype,
        row_number() over(partition by t.registno order by t.endcasedate desc) rn
        from  tmp_lm_fanqizha_prplclaim t
        where t.dml_type<>'D') a 
where a.recancelflag is null --剔除重开案件
   and a.rn = 1
   and a.CASETYPE in ('0', '1', '3') --注销拒赔类型：0注销、1拒赔、2正常、3零结案、4注销申请、5拒赔申请、6零结案申请

union all 

select 
     a.registno                               as registno                         
    ,a.endcasedate                            as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,sum(b.sumclaim)                          as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,case when a.recancelflag is null 
        or a.recancelflag='' then '0'  
        else '1' end                          as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,''                                       as first_compensate_date            
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from (
    select t.registno,t.claimno,t.endcasedate,t.recancelflag,t.casetype,
        row_number() over(partition by t.registno order by t.endcasedate desc) rn
        from  tmp_lm_fanqizha_prplclaim t
        WHERE T.dml_type<>'D') a
  inner join tmp_lm_fanqizha_prplclaim b
     on a.registno = b.registno  
where a.rn = 1
and b.dml_type <> 'D'
group by a.registno,a.endcasedate,
case when a.recancelflag is null or a.recancelflag='' then '0' else '1' end

union all 

select 
     a.registno                               as registno                        
    ,''                                       as endcasedate                     
    ,''                                       as claim_type                      
    ,''                                       as endcase_cnt                     
    ,''                                       as endcase_money                   
    ,''                                       as endcase_status                  
    ,''                                       as check_af_rulename               
    ,''                                       as check_af_num                    
    ,''                                       as check_af_operate_time           
    ,''                                       as check_af_sign                   
    ,''                                       as checkercode                     
    ,''                                       as checkusername                   
    ,''                                       as check_comcode                   
    ,''                                       as checkdate                       
    ,''                                       as licenseno                       
    ,''                                       as damage_time                     
    ,''                                       as gen_siu_flag                    
    ,''                                       as gen_siu_time                    
    ,''                                       as check_fraud_time                
    ,''                                       as check_fraud_flag                
    ,''                                       as rejected_flag                   
    ,''                                       as check_frand_rulename            
    ,''                                       as check_frand_rl_money            
    ,''                                       as recancelflag                    
    ,a.scalperscore                           as scalper_score_810               
    ,''                                       as scalper_score_70                
    ,a.operatetimeforhis                      as scalper_time_810                
    ,''                                       as scalper_time_70                 
    ,''                                       as scalper_rulename_70             
    ,''                                       as reduce_comp_no                  
    ,''                                       as reduce_comp_result              
    ,''                                       as reduce_comp_audit_time          
    ,''                                       as reduce_comp_audit_usercode      
    ,''                                       as reduce_comp_money               
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime          
    ,''                                       as check_schedule_phone_straight   
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                  
    ,''                                       as check_submit_app                
    ,''                                       as isdoautocompensate              
    ,''                                       as allcollecttime                  
    ,''                                       as certa_af_rulename               
    ,''                                       as certa_af_num                    
    ,''                                       as certa_af_sign                   
    ,''                                       as certa_af_operate_time           
    ,''                                       as certa_usercode                  
    ,''                                       as certa_username                  
    ,''                                       as certa_comcode                   
    ,''                                       as certa_date                      
    ,''                                       as certa_fraud_time                
    ,''                                       as certa_fraud_flag                
    ,''                                       as certa_frand_rulename            
    ,''                                       as certa_frand_rl_money            
    ,''                                       as first_compensate_date           
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                     
    ,''                                       as etl_sys_cd                      
    ,''                                       as etl_job                         
    ,''                                       as etl_src                         
    ,''                                       as etl_inst_dttm                   
    ,''                                       as etl_upd_dttm                    
from 
(
    select 
         registno
        ,nvl(score,'0') as scalperscore
        ,operatetimeforhis
        ,row_number() over(partition by registno order by operatetimeforhis desc) rn
    from ch_zjc.clmbusi_prplreversegraftinfo                                   
    where dml_type != 'D'
        and score >= 810 
)a
where a.rn = 1

union all 

select 
     a.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,a.sumgraftrulescore                      as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,a.operatetimeforhis                      as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,''                                       as first_compensate_date            
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from 
(
    select 
         registno
        ,nvl(sumgraftrulescore,'0') as sumgraftrulescore
        ,operatetimeforhis
        ,row_number() over(partition by registno order by operatetimeforhis desc) rn
    from ch_zjc.clmbusi_prplreversegraftruleinfo                                  
    where dml_type != 'D'
        and sumgraftrulescore >= 70 
)a
where a.rn = 1

"

# 插入字段-案件号 查勘结束时间 线上案件成功率 到临时中间表
# table_tmp_4   ${owner_1}.tmp_claim_regist_base_info_4
query_6="
select 
     a.registno                      as registno
    ,a.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from 
(
    select 
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where lower(taskcatalog) = 'carlossapproval'   --'2021-03-30, 原taskcatalog = 'Check'修改为 taskcatalog = 'carlossapproval'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) a 
inner join (select registno --报案号
              ,endtime --任务结束时间
              ,comcode --承保机构
              ,isphonestraight --是否电话直赔 0否 1是
              ,row_number() over(partition by registno order by endtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_task --工作流任务表
         where lower(taskcatalog) = 'schedule' --调度  
         and isphonestraight = '1' --是否电话直赔 0否 1是
         and businessstatus = '2'
         and endtime is not null
         and endtime <> ''
        and dml_type<>'D'
        ) clmbusi_t_edf_taskb --工作流任务表(20210401新增调度环节为线上条件)
 on a.registno =clmbusi_t_edf_taskb.registno
where a.rn = 1 and clmbusi_t_edf_taskb.rn = 1
union
select 
     b.registno                      as registno
    ,b.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from 
(
    select 
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where lower(taskcatalog) = 'carlossapproval'  --'2021-03-30, 原taskcatalog = 'Check'修改为 taskcatalog = 'carlossapproval'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) b 
 inner join (select registno --报案号
              ,endtime --任务结束时间
              ,comcode --承保机构
              ,isphonestraight --是否电话直赔 0否 1是
              ,row_number() over(partition by registno order by endtime desc) rn --排序字段
          from ch_zjc.clmbusi_t_edf_taskhis --工作流任务表
         where lower(taskcatalog) = 'schedule' --调度  
         and isphonestraight = '1' --是否电话直赔 0否 1是
         and businessstatus = '2'
         and endtime is not null
         and endtime <> ''
        and dml_type<>'D'
        ) clmbusi_t_edf_taskhisb --工作流任务表(20210401新增调度环节为线上条件)
on b.registno = clmbusi_t_edf_taskhisb.registno
where b.rn = 1 and clmbusi_t_edf_taskhisb.rn = 1
"


# 插入字段-案件号 查勘结束时间 移动APP查勘使用率 到临时中间表
# table_tmp_9   ${owner_1}.tmp_claim_regist_base_info_9
query_7="
select 
     a.registno                      as registno
    ,a.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from 
(
    select 
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by createtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where taskcatalog = 'Check'
        and dml_type != 'D'
) a 
where a.rn = 1
union
select 
     b.registno                      as registno
    ,b.check_endtime                 as check_endtime
    ,nvl(check_phone_straight,'0')     as check_phone_straight
from 
(
    select 
         registno as registno
        ,endtime as check_endtime
        ,isphonestraight as check_phone_straight
        ,row_number() over(partition by registno order by createtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Check'
        and dml_type != 'D'
) b 
where b.rn = 1

"

# 插入字段-案件号 查勘结束时间-是否电话直接赔付 到临时表
# table_tmp_1   ${owner_1}.tmp_claim_regist_base_info_1
query_8="
select 
     a.registno                               as registno                         -- '案件号'
    ,''                                       as endcasedate                      -- '最后结案日期 '
    ,''                                       as claim_type                       -- '立案的个数 1表示单个立案 2表示混合立案'
    ,''                                       as endcase_cnt                      -- '已经结案件数   立案数'
    ,''                                       as endcase_money                    -- '结案金额'
    ,''                                       as endcase_status                   -- '结案状态 1 结案 0 未结案'
    ,''                                       as check_af_rulename                -- '查勘_反欺诈规则-5使用||进行拼接'
    ,''                                       as check_af_num                     -- '查勘触发反欺诈次数'
    ,''                                       as check_af_operate_time            -- '查勘_反欺诈触发时间'
    ,''                                       as check_af_sign                    -- '查勘触发反欺诈规则状态1 触发0未触发'
    ,''                                       as checkercode                      -- '查勘人代码'
    ,''                                       as checkusername                    -- '查勘人姓名'
    ,''                                       as check_comcode                    -- '查勘人归属机构代码'
    ,''                                       as checkdate                        -- '查勘日期'
    ,''                                       as licenseno                        -- '车牌号码'
    ,''                                       as damage_time                      -- '出险日期时间'
    ,''                                       as gen_siu_flag                     -- '发起一般调查或者SIU调查标识'
    ,''                                       as gen_siu_time                     -- '发起一般调查或者SIU调查时间'
    ,''                                       as check_fraud_time                 -- '欺诈发生时间'
    ,''                                       as check_fraud_flag                 -- '欺诈标识1表示发生欺诈'
    ,''                                       as rejected_flag                    -- '拒赔标识'
    ,''                                       as check_frand_rulename             -- '欺诈规则描述'
    ,''                                       as check_frand_rl_money             -- '欺诈挽回金额'
    ,''                                       as recancelflag                     -- '重开标识 1重开0未重开'
    ,''                                       as scalper_score_810                -- '反嫁接风险数据模型评分_810'
    ,''                                       as scalper_score_70                 -- '反嫁接规则集评分_70'
    ,''                                       as scalper_time_810                 -- '反嫁接风险数据模型评分_810_时间'
    ,''                                       as scalper_time_70                  -- '反嫁接规则集评分_70_时间'
    ,''                                       as scalper_rulename_70              -- '反嫁接规则集评分_规则拼接字符串'
    ,''                                       as reduce_comp_no                   -- '降赔金_批次号reduce_compensation'
    ,''                                       as reduce_comp_result               -- '降赔金是否同意'
    ,''                                       as reduce_comp_audit_time           -- '任务结束日期-降赔金审核通过时间'
    ,''                                       as reduce_comp_audit_usercode       -- '降赔金_个人队列 定损员代码'
    ,''                                       as reduce_comp_money                -- '人伤反嫁接_降损金减少金额'
    ,a.check_endtime                          as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,a.check_phone_straight                   as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           -- '查勘_调度_任务结束时间'
    ,''                                       as check_schedule_phone_straight    -- '查勘_调度_是否电话直赔 0否 1是 '
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   -- '承保机构代码'
    ,''                                       as check_submit_app                 -- '查勘使用APP提交_1是_空和0不是'
    ,''                                       as isdoautocompensate               -- '是否做自动理算:0 否、1 是'
    ,''                                       as allcollecttime                   -- '单证收集齐全时间'
    ,''                                       as certa_af_rulename                -- '定损_反欺诈规则-5使用||进行拼接'
    ,''                                       as certa_af_num                     -- '定损触发反欺诈次数'
    ,''                                       as certa_af_sign                    -- '定损触发反欺诈规则状态1 触发0未触发'
    ,''                                       as certa_af_operate_time            -- '定损_反欺诈触发时间'
    ,''                                       as certa_usercode                   -- '定损人代码'
    ,''                                       as certa_username                   -- '定损人姓名'
    ,''                                       as certa_comcode                    -- '定损人归属机构代码'
    ,''                                       as certa_date                       -- '定损日期'
    ,''                                       as certa_fraud_time                 -- '定损_欺诈发生时间'
    ,''                                       as certa_fraud_flag                 -- '定损_欺诈标识1表示发生欺诈'
    ,''                                       as certa_frand_rulename             -- '定损_规则名称拼接'
    ,''                                       as certa_frand_rl_money             -- '定损_欺诈挽回金额'
    ,''                                       as first_compensate_date            -- '最早理算时间'
    ,''                                       as compensate_submit_app            -- '理算使用APP提交 1是 0否'
    ,''                                       as etl_stat_cd                      --'数据状态代码'
    ,''                                       as etl_sys_cd                       --'数据来源系统代码'
    ,''                                       as etl_job                          --'Etl脚本名'
    ,''                                       as etl_src                          --'源表名'
    ,''                                       as etl_inst_dttm                    --'记录插入时间'
    ,''                                       as etl_upd_dttm                     --'数据更新时间'
from ${table_tmp_4}   a 
union all 
select 
     a.registno                               as registno                         -- '案件号'
    ,''                                       as endcasedate                      -- '最后结案日期 '
    ,''                                       as claim_type                       -- '立案的个数 1表示单个立案 2表示混合立案'
    ,''                                       as endcase_cnt                      -- '已经结案件数   立案数'
    ,''                                       as endcase_money                    -- '结案金额'
    ,''                                       as endcase_status                   -- '结案状态 1 结案 0 未结案'
    ,''                                       as check_af_rulename                -- '查勘_反欺诈规则-5使用||进行拼接'
    ,''                                       as check_af_num                     -- '查勘触发反欺诈次数'
    ,''                                       as check_af_operate_time            -- '查勘_反欺诈触发时间'
    ,''                                       as check_af_sign                    -- '查勘触发反欺诈规则状态1 触发0未触发'
    ,''                                       as checkercode                      -- '查勘人代码'
    ,''                                       as checkusername                    -- '查勘人姓名'
    ,''                                       as check_comcode                    -- '查勘人归属机构代码'
    ,''                                       as checkdate                        -- '查勘日期'
    ,''                                       as licenseno                        -- '车牌号码'
    ,''                                       as damage_time                      -- '出险日期时间'
    ,''                                       as gen_siu_flag                     -- '发起一般调查或者SIU调查标识'
    ,''                                       as gen_siu_time                     -- '发起一般调查或者SIU调查时间'
    ,''                                       as check_fraud_time                 -- '欺诈发生时间'
    ,''                                       as check_fraud_flag                 -- '欺诈标识1表示发生欺诈'
    ,''                                       as rejected_flag                    -- '拒赔标识'
    ,''                                       as check_frand_rulename             -- '欺诈规则描述'
    ,''                                       as check_frand_rl_money             -- '欺诈挽回金额'
    ,''                                       as recancelflag                     -- '重开标识 1重开0未重开'
    ,''                                       as scalper_score_810                -- '反嫁接风险数据模型评分_810'
    ,''                                       as scalper_score_70                 -- '反嫁接规则集评分_70'
    ,''                                       as scalper_time_810                 -- '反嫁接风险数据模型评分_810_时间'
    ,''                                       as scalper_time_70                  -- '反嫁接规则集评分_70_时间'
    ,''                                       as scalper_rulename_70              -- '反嫁接规则集评分_规则拼接字符串'
    ,''                                       as reduce_comp_no                   -- '降赔金_批次号reduce_compensation'
    ,''                                       as reduce_comp_result               -- '降赔金是否同意'
    ,''                                       as reduce_comp_audit_time           -- '任务结束日期-降赔金审核通过时间'
    ,''                                       as reduce_comp_audit_usercode       -- '降赔金_个人队列 定损员代码'
    ,''                                       as reduce_comp_money                -- '人伤反嫁接_降损金减少金额'
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,a.check_endtime                          as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,a.check_phone_straight                   as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           -- '查勘_调度_任务结束时间'
    ,''                                       as check_schedule_phone_straight    -- '查勘_调度_是否电话直赔 0否 1是 '
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   -- '承保机构代码'
    ,''                                       as check_submit_app                 -- '查勘使用APP提交_1是_空和0不是'
    ,''                                       as isdoautocompensate               -- '是否做自动理算:0 否、1 是'
    ,''                                       as allcollecttime                   -- '单证收集齐全时间'
    ,''                                       as certa_af_rulename                -- '定损_反欺诈规则-5使用||进行拼接'
    ,''                                       as certa_af_num                     -- '定损触发反欺诈次数'
    ,''                                       as certa_af_sign                    -- '定损触发反欺诈规则状态1 触发0未触发'
    ,''                                       as certa_af_operate_time            -- '定损_反欺诈触发时间'
    ,''                                       as certa_usercode                   -- '定损人代码'
    ,''                                       as certa_username                   -- '定损人姓名'
    ,''                                       as certa_comcode                    -- '定损人归属机构代码'
    ,''                                       as certa_date                       -- '定损日期'
    ,''                                       as certa_fraud_time                 -- '定损_欺诈发生时间'
    ,''                                       as certa_fraud_flag                 -- '定损_欺诈标识1表示发生欺诈'
    ,''                                       as certa_frand_rulename             -- '定损_规则名称拼接'
    ,''                                       as certa_frand_rl_money             -- '定损_欺诈挽回金额'
    ,''                                       as first_compensate_date            -- '最早理算时间'
    ,''                                       as compensate_submit_app            -- '理算使用APP提交 1是 0否'
    ,''                                       as etl_stat_cd                      --'数据状态代码'
    ,''                                       as etl_sys_cd                       --'数据来源系统代码'
    ,''                                       as etl_job                          --'Etl脚本名'
    ,''                                       as etl_src                          --'源表名'
    ,''                                       as etl_inst_dttm                    --'记录插入时间'
    ,''                                       as etl_upd_dttm                     --'数据更新时间'
from ${table_tmp_9}    a 

"

# 插入字段-案件号 查勘调度时间 到临时中间表
# table_tmp_5   ${owner_1}.tmp_claim_regist_base_info_5
query_9="
select 
     a.registno                         as registno
    ,a.check_schedule_endtime           as check_schedule_endtime
    ,a.check_schedule_phone_straight    as check_schedule_phone_straight
from 
(
    select 
         registno as registno
        ,endtime  as check_schedule_endtime
        ,isphonestraight as check_schedule_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_task
    where taskcatalog = 'Schedule'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) a 
where a.rn = 1
union
select 
     b.registno                         as registno
    ,b.check_schedule_endtime           as check_schedule_endtime
    ,b.check_schedule_phone_straight    as check_schedule_phone_straight
from 
(
    select 
         registno as registno
        ,endtime  as check_schedule_endtime
        ,isphonestraight as check_schedule_phone_straight
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Schedule'
        and isphonestraight = '1'
        and businessstatus = '2'
        and dml_type != 'D'
) b 
where b.rn = 1

"

# 插入字段-案件号 查勘调度时间 到临时中间表
# table_tmp_8   ${owner_1}.tmp_claim_regist_base_info_8
query_10="
with tmp_nbs_prplclaim_temp1 as(
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
from ch_zjc.clmbusi_prplclaim a --立案表
left join (select b.registno from ch_zjc.clmbusi_prplclaim b where b.dml_type <> 'D' and (b.endcasedate is null or b.endcasedate = '')) aa
on a.registno = aa.registno
where aa.registno is null
and a.dml_type <> 'D'
),
tmp_nbs_prplclaim_temp2 as(
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
from tmp_nbs_prplclaim_temp1 a --整案结案
inner join  (select b.registno 
from tmp_nbs_prplclaim_temp1 b 
where (b.recaseno is null or b.recaseno = 0)) aa --剔除重开
on a.registno = aa.registno
)

select 
      a.registno as registno
	 ,max(a.endcasedate) as check_schedule_stint_endtime
  from tmp_nbs_prplclaim_temp2 a group by registno
"
# 插入字段-案件号 查勘调度时间 到临时中间表  (2021-04-12 修改逻辑，恢复原逻辑)
# table_tmp_13   ${owner_1}.tmp_claim_regist_base_info_12
query_21="
select  a.registno                                as registno
        ,a.check_schedule_stint_endtime           as check_schedule_stint_endtime_new
  from (
        select  registno as registno
                ,endtime  as check_schedule_stint_endtime
                ,row_number() over(partition by registno order by endtime desc) rn
          from ch_zjc.clmbusi_t_edf_task
         where taskcatalog = 'Schedule'
           and businessstatus = '2'
           and dml_type != 'D'
        ) a 
where a.rn = 1
union
select b.registno                         as registno
       ,b.check_schedule_stint_endtime    as check_schedule_stint_endtime_new
from 
(
    select 
         registno as registno
        ,endtime  as check_schedule_stint_endtime
        ,row_number() over(partition by registno order by endtime desc) rn
    from ch_zjc.clmbusi_t_edf_taskhis
    where taskcatalog = 'Schedule'
        and businessstatus = '2'
        and dml_type != 'D'
) b 
where b.rn = 1

"




# 插入字段-案件号 查勘_任务调度结束时间 到临时表
# 插入字段-案件号 承保机构代码 到临时表
# 插入字段-案件号 查勘使用APP提交 到临时表
# 插入字段-案件号 自动理算标记 单证收集完成时间  理算使用APP提交 到临时表
# table_tmp_1   ${owner_1}.tmp_claim_regist_base_info_1
query_11="
select 
     a.registno                               as registno                         -- '案件号'
    ,''                                       as endcasedate                      -- '最后结案日期 '
    ,''                                       as claim_type                       -- '立案的个数 1表示单个立案 2表示混合立案'
    ,''                                       as endcase_cnt                      -- '已经结案件数   立案数'
    ,''                                       as endcase_money                    -- '结案金额'
    ,''                                       as endcase_status                   -- '结案状态 1 结案 0 未结案'
    ,''                                       as check_af_rulename                -- '查勘_反欺诈规则-5使用||进行拼接'
    ,''                                       as check_af_num                     -- '查勘触发反欺诈次数'
    ,''                                       as check_af_operate_time            -- '查勘_反欺诈触发时间'
    ,''                                       as check_af_sign                    -- '查勘触发反欺诈规则状态1 触发0未触发'
    ,''                                       as checkercode                      -- '查勘人代码'
    ,''                                       as checkusername                    -- '查勘人姓名'
    ,''                                       as check_comcode                    -- '查勘人归属机构代码'
    ,''                                       as checkdate                        -- '查勘日期'
    ,''                                       as licenseno                        -- '车牌号码'
    ,''                                       as damage_time                      -- '出险日期时间'
    ,''                                       as gen_siu_flag                     -- '发起一般调查或者SIU调查标识'
    ,''                                       as gen_siu_time                     -- '发起一般调查或者SIU调查时间'
    ,''                                       as check_fraud_time                 -- '欺诈发生时间'
    ,''                                       as check_fraud_flag                 -- '欺诈标识1表示发生欺诈'
    ,''                                       as rejected_flag                    -- '拒赔标识'
    ,''                                       as check_frand_rulename             -- '欺诈规则描述'
    ,''                                       as check_frand_rl_money             -- '欺诈挽回金额'
    ,''                                       as recancelflag                     -- '重开标识 1重开0未重开'
    ,''                                       as scalper_score_810                -- '反嫁接风险数据模型评分_810'
    ,''                                       as scalper_score_70                 -- '反嫁接规则集评分_70'
    ,''                                       as scalper_time_810                 -- '反嫁接风险数据模型评分_810_时间'
    ,''                                       as scalper_time_70                  -- '反嫁接规则集评分_70_时间'
    ,''                                       as scalper_rulename_70              -- '反嫁接规则集评分_规则拼接字符串'
    ,''                                       as reduce_comp_no                   -- '降赔金_批次号reduce_compensation'
    ,''                                       as reduce_comp_result               -- '降赔金是否同意'
    ,''                                       as reduce_comp_audit_time           -- '任务结束日期-降赔金审核通过时间'
    ,''                                       as reduce_comp_audit_usercode       -- '降赔金_个人队列 定损员代码'
    ,''                                       as reduce_comp_money                -- '人伤反嫁接_降损金减少金额'
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,a.check_schedule_endtime                 as check_schedule_endtime           -- '查勘_调度_任务结束时间'
    ,a.check_schedule_phone_straight          as check_schedule_phone_straight    -- '查勘_调度_是否电话直赔 0否 1是 '
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   -- '承保机构代码'
    ,''                                       as check_submit_app                 -- '查勘使用APP提交_1是_空和0不是'
    ,''                                       as isdoautocompensate               -- '是否做自动理算:0 否、1 是'
    ,''                                       as allcollecttime                   -- '单证收集齐全时间'
    ,''                                       as certa_af_rulename                -- '定损_反欺诈规则-5使用||进行拼接'
    ,''                                       as certa_af_num                     -- '定损触发反欺诈次数'
    ,''                                       as certa_af_sign                    -- '定损触发反欺诈规则状态1 触发0未触发'
    ,''                                       as certa_af_operate_time            -- '定损_反欺诈触发时间'
    ,''                                       as certa_usercode                   -- '定损人代码'
    ,''                                       as certa_username                   -- '定损人姓名'
    ,''                                       as certa_comcode                    -- '定损人归属机构代码'
    ,''                                       as certa_date                       -- '定损日期'
    ,''                                       as certa_fraud_time                 -- '定损_欺诈发生时间'
    ,''                                       as certa_fraud_flag                 -- '定损_欺诈标识1表示发生欺诈'
    ,''                                       as certa_frand_rulename             -- '定损_规则名称拼接'
    ,''                                       as certa_frand_rl_money             -- '定损_欺诈挽回金额'
    ,''                                       as first_compensate_date            -- '最早理算时间'
    ,''                                       as compensate_submit_app            -- '理算使用APP提交 1是 0否'
    ,''                                       as etl_stat_cd                      --'数据状态代码'
    ,''                                       as etl_sys_cd                       --'数据来源系统代码'
    ,''                                       as etl_job                          --'Etl脚本名'
    ,''                                       as etl_src                          --'源表名'
    ,''                                       as etl_inst_dttm                    --'记录插入时间'
    ,''                                       as etl_upd_dttm                     --'数据更新时间'
from ${table_tmp_5}  a 

union all 

select 
     a.registno                               as registno                         -- '案件号'
    ,''                                       as endcasedate                      -- '最后结案日期 '
    ,''                                       as claim_type                       -- '立案的个数 1表示单个立案 2表示混合立案'
    ,''                                       as endcase_cnt                      -- '已经结案件数   立案数'
    ,''                                       as endcase_money                    -- '结案金额'
    ,''                                       as endcase_status                   -- '结案状态 1 结案 0 未结案'
    ,''                                       as check_af_rulename                -- '查勘_反欺诈规则-5使用||进行拼接'
    ,''                                       as check_af_num                     -- '查勘触发反欺诈次数'
    ,''                                       as check_af_operate_time            -- '查勘_反欺诈触发时间'
    ,''                                       as check_af_sign                    -- '查勘触发反欺诈规则状态1 触发0未触发'
    ,''                                       as checkercode                      -- '查勘人代码'
    ,''                                       as checkusername                    -- '查勘人姓名'
    ,''                                       as check_comcode                    -- '查勘人归属机构代码'
    ,''                                       as checkdate                        -- '查勘日期'
    ,''                                       as licenseno                        -- '车牌号码'
    ,''                                       as damage_time                      -- '出险日期时间'
    ,''                                       as gen_siu_flag                     -- '发起一般调查或者SIU调查标识'
    ,''                                       as gen_siu_time                     -- '发起一般调查或者SIU调查时间'
    ,''                                       as check_fraud_time                 -- '欺诈发生时间'
    ,''                                       as check_fraud_flag                 -- '欺诈标识1表示发生欺诈'
    ,''                                       as rejected_flag                    -- '拒赔标识'
    ,''                                       as check_frand_rulename             -- '欺诈规则描述'
    ,''                                       as check_frand_rl_money             -- '欺诈挽回金额'
    ,''                                       as recancelflag                     -- '重开标识 1重开0未重开'
    ,''                                       as scalper_score_810                -- '反嫁接风险数据模型评分_810'
    ,''                                       as scalper_score_70                 -- '反嫁接规则集评分_70'
    ,''                                       as scalper_time_810                 -- '反嫁接风险数据模型评分_810_时间'
    ,''                                       as scalper_time_70                  -- '反嫁接规则集评分_70_时间'
    ,''                                       as scalper_rulename_70              -- '反嫁接规则集评分_规则拼接字符串'
    ,''                                       as reduce_comp_no                   -- '降赔金_批次号reduce_compensation'
    ,''                                       as reduce_comp_result               -- '降赔金是否同意'
    ,''                                       as reduce_comp_audit_time           -- '任务结束日期-降赔金审核通过时间'
    ,''                                       as reduce_comp_audit_usercode       -- '降赔金_个人队列 定损员代码'
    ,''                                       as reduce_comp_money                -- '人伤反嫁接_降损金减少金额'
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           -- '查勘_调度_任务结束时间'
    ,''                                       as check_schedule_phone_straight    -- '查勘_调度_是否电话直赔 0否 1是 '
    ,a.check_schedule_stint_endtime           as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   -- '承保机构代码'
    ,''                                       as check_submit_app                 -- '查勘使用APP提交_1是_空和0不是'
    ,''                                       as isdoautocompensate               -- '是否做自动理算:0 否、1 是'
    ,''                                       as allcollecttime                   -- '单证收集齐全时间'
    ,''                                       as certa_af_rulename                -- '定损_反欺诈规则-5使用||进行拼接'
    ,''                                       as certa_af_num                     -- '定损触发反欺诈次数'
    ,''                                       as certa_af_sign                    -- '定损触发反欺诈规则状态1 触发0未触发'
    ,''                                       as certa_af_operate_time            -- '定损_反欺诈触发时间'
    ,''                                       as certa_usercode                   -- '定损人代码'
    ,''                                       as certa_username                   -- '定损人姓名'
    ,''                                       as certa_comcode                    -- '定损人归属机构代码'
    ,''                                       as certa_date                       -- '定损日期'
    ,''                                       as certa_fraud_time                 -- '定损_欺诈发生时间'
    ,''                                       as certa_fraud_flag                 -- '定损_欺诈标识1表示发生欺诈'
    ,''                                       as certa_frand_rulename             -- '定损_规则名称拼接'
    ,''                                       as certa_frand_rl_money             -- '定损_欺诈挽回金额'
    ,''                                       as first_compensate_date            -- '最早理算时间'
    ,''                                       as compensate_submit_app            -- '理算使用APP提交 1是 0否'
    ,''                                       as etl_stat_cd                      --'数据状态代码'
    ,''                                       as etl_sys_cd                       --'数据来源系统代码'
    ,''                                       as etl_job                          --'Etl脚本名'
    ,''                                       as etl_src                          --'源表名'
    ,''                                       as etl_inst_dttm                    --'记录插入时间'
    ,''                                       as etl_upd_dttm                     --'数据更新时间'
from ${table_tmp_8}   a 

union all 

select 
     a.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,a.comcode                                as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,''                                       as first_compensate_date            
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from ch_zjc.clmbusi_prplregist  a 
where a.dml_type != 'D'

union all 

select 
     a.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,nvl(a.isnewappsubmit,'0')                as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,''                                       as first_compensate_date            
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from ch_zjc.clmbusi_prplcheck  a 
where a.dml_type != 'D'

union all 

select 
     b.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,max(nvl(a.isdoautocompensate,'0'))       as isdoautocompensate               
    ,max(a.allcollecttime)                    as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,''                                       as first_compensate_date            
    ,max(nvl(a.isnewappsubmit,'0'))           as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from ch_zjc.clmbusi_prplaccidentcertificate  a 
inner join ch_zjc.clmbusi_prplaccidentcaserelated  b 
    on a.accidentno = b.accidentno
where a.dml_type != 'D'
    and b.dml_type != 'D'
group by b.registno


"

# 插入字段-案件号 理算时间 到临时表
# 插入字段-案件号 触发时间 到临时表
# 插入字段-案件号 定损信息 到临时表
# 插入字段-案件号 欺诈标记 到临时表
# table_tmp_1   ${owner_1}.tmp_claim_regist_base_info_1
query_12="
select 
     a.registno                               as registno                         
    ,''                                       as endcasedate                      
    ,''                                       as claim_type                       
    ,''                                       as endcase_cnt                      
    ,''                                       as endcase_money                    
    ,''                                       as endcase_status                   
    ,''                                       as check_af_rulename                
    ,''                                       as check_af_num                     
    ,''                                       as check_af_operate_time            
    ,''                                       as check_af_sign                    
    ,''                                       as checkercode                      
    ,''                                       as checkusername                    
    ,''                                       as check_comcode                    
    ,''                                       as checkdate                        
    ,''                                       as licenseno                        
    ,''                                       as damage_time                      
    ,''                                       as gen_siu_flag                     
    ,''                                       as gen_siu_time                     
    ,''                                       as check_fraud_time                 
    ,''                                       as check_fraud_flag                 
    ,''                                       as rejected_flag                    
    ,''                                       as check_frand_rulename             
    ,''                                       as check_frand_rl_money             
    ,''                                       as recancelflag                     
    ,''                                       as scalper_score_810                
    ,''                                       as scalper_score_70                 
    ,''                                       as scalper_time_810                 
    ,''                                       as scalper_time_70                  
    ,''                                       as scalper_rulename_70              
    ,''                                       as reduce_comp_no                   
    ,''                                       as reduce_comp_result               
    ,''                                       as reduce_comp_audit_time           
    ,''                                       as reduce_comp_audit_usercode       
    ,''                                       as reduce_comp_money                
    ,''                                       as check_endtime                    -- '查勘_任务结束时间 线上案件成功率'
    ,''                                       as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,''                                       as check_schedule_endtime           
    ,''                                       as check_schedule_phone_straight    
    ,''                                       as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,''                                       as policy_comcode                   
    ,''                                       as check_submit_app                 
    ,''                                       as isdoautocompensate               
    ,''                                       as allcollecttime                   
    ,''                                       as certa_af_rulename                
    ,''                                       as certa_af_num                     
    ,''                                       as certa_af_sign                    
    ,''                                       as certa_af_operate_time            
    ,''                                       as certa_usercode                   
    ,''                                       as certa_username                   
    ,''                                       as certa_comcode                    
    ,''                                       as certa_date                       
    ,''                                       as certa_fraud_time                 
    ,''                                       as certa_fraud_flag                 
    ,''                                       as certa_frand_rulename             
    ,''                                       as certa_frand_rl_money             
    ,a.inserttimeforhis                       as first_compensate_date            
    ,''                                       as compensate_submit_app
    ,''                                       as etl_stat_cd                      
    ,''                                       as etl_sys_cd                       
    ,''                                       as etl_job                          
    ,''                                       as etl_src                          
    ,''                                       as etl_inst_dttm                    
    ,''                                       as etl_upd_dttm                     
from 
(
    select 
         registno
        ,inserttimeforhis
        ,row_number() over(partition by registno order by inserttimeforhis desc) nn
    from ch_zjc.clmbusi_prplcompensate
    where dml_type != 'D'
   and underwriteflag in ('1','3')
   and compensatemode not in ('7','14')
   and validstatus is null
)a
where a.nn = 1

union all 

select
     a.registno
    , '' as endcasedate
    , '' as claim_type
    , '' as endcase_cnt
    , '' as endcase_money
    , '' as endcase_status
    , '' as check_af_rulename
    , '' as check_af_num
    , '' as check_af_operate_time
    , '' as check_af_sign
    , '' as checkercode
    , '' as checkusername
    , '' as check_comcode
    , '' as checkdate
    , '' as licenseno
    , '' as damage_time
    , '' as gen_siu_flag
    , '' as gen_siu_time
    , '' as check_fraud_time
    , '' as check_fraud_flag
    , '' as rejected_flag
    , '' as check_frand_rulename
    , '' as check_frand_rl_money
    , '' as recancelflag
    , '' as scalper_score_810
    , '' as scalper_score_70
    , '' as scalper_time_810
    , '' as scalper_time_70
    , '' as scalper_rulename_70
    , '' as reduce_comp_no
    , '' as reduce_comp_result
    , '' as reduce_comp_audit_time
    , '' as reduce_comp_audit_usercode
    , '' as reduce_comp_money
    , '' as check_endtime
    , '' as check_phone_straight
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    , '' as check_schedule_endtime
    , '' as check_schedule_phone_straight
    , '' as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    , '' as policy_comcode
    , '' as check_submit_app
    , '' as isdoautocompensate
    , '' as allcollecttime
    , substr(concat_ws('/',collect_set(a.rulename)), 0, 2000) as certa_af_rulename  --触发件数】清单：
    , count(1) as certa_af_num
    , case when count(1)>0 then '1'  else '0' 
      end             as certa_af_sign
    , max(a.operatetimeforhis) as certa_af_operate_time
    , '' as certa_usercode
    , '' as certa_username
    , '' as certa_comcode
    , '' as certa_date
    , '' as certa_fraud_time
    , '' as certa_fraud_flag
    , '' as certa_frand_rulename
    , '' as certa_frand_rl_money
    , '' as first_compensate_date
    , '' as compensate_submit_app
    , '' as etl_stat_cd
    , '' as etl_sys_cd
    , '' as etl_job
    , '' as etl_src
    , '' as etl_inst_dttm
    , '' as etl_upd_dttm
from ch_zjc.clmbusi_prplriskrespruleinfo a
where a.nodetype = 'certa'
and a.dml_type != 'D'
group by a.registno

union all 

select 
     b.registno as registno
    ,'' as endcasedate
    ,'' as claim_type
    ,'' as endcase_cnt
    ,'' as endcase_money
    ,'' as endcase_status
    ,'' as check_af_rulename
    ,'' as check_af_num
    ,'' as check_af_operate_time
    ,'' as check_af_sign
    ,'' as checkercode
    ,'' as checkusername
    ,'' as check_comcode
    ,'' as checkdate
    ,'' as licenseno
    ,'' as damage_time
    ,'' as gen_siu_flag
    ,'' as gen_siu_time
    ,'' as check_fraud_time
    ,'' as check_fraud_flag
    ,'' as rejected_flag
    ,'' as check_frand_rulename
    ,'' as check_frand_rl_money
    ,'' as recancelflag
    ,'' as scalper_score_810
    ,'' as scalper_score_70
    ,'' as scalper_time_810
    ,'' as scalper_time_70
    ,'' as scalper_rulename_70
    ,'' as reduce_comp_no
    ,'' as reduce_comp_result
    ,'' as reduce_comp_audit_time
    ,'' as reduce_comp_audit_usercode
    ,'' as reduce_comp_money
    ,'' as check_endtime
    ,'' as check_phone_straight
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,'' as check_schedule_endtime
    ,'' as check_schedule_phone_straight
    ,'' as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    ,'' as policy_comcode
    ,'' as check_submit_app
    ,'' as isdoautocompensate
    ,'' as allcollecttime
    ,'' as certa_af_rulename
    ,'' as certa_af_num
    ,'' as certa_af_sign
    ,'' as certa_af_operate_time
    ,a.checkercode as certa_usercode
    ,d.username as certa_username
    ,d.comcode as certa_comcode
    ,a.checkdate as certa_date
    ,'' as certa_fraud_time
    ,'' as certa_fraud_flag
    ,'' as certa_frand_rulename
    ,'' as certa_frand_rl_money
    ,'' as first_compensate_date
    ,'' as compensate_submit_app
    ,'' as etl_stat_cd
    ,'' as etl_sys_cd
    ,'' as etl_job
    ,'' as etl_src
    ,'' as etl_inst_dttm
    ,'' as etl_upd_dttm
from ch_zjc.clmbusi_prplaccidentcheck a
inner join ch_zjc.clmbusi_prplaccidentcaserelated b     
     on b.accidentno = a.accidentno
inner join ch_zjc.clmbusi_prplaccidentinfo c            
     on b.accidentno = c.accidentno
inner join ch_zjc.clmbusi_prpduser d                    
     on a.checkercode = d.usercode
where a.dml_type != 'D' 
    and b.dml_type != 'D'
    and c.dml_type != 'D'
    and d.dml_type != 'D'

union all 

select 
     a.registno                 as registno
    , ''                          as endcasedate
    , ''                          as claim_type
    , ''                          as endcase_cnt
    , ''                          as endcase_money
    , ''                          as endcase_status
    , ''                          as check_af_rulename
    , ''                          as check_af_num
    , ''                          as check_af_operate_time
    , ''                          as check_af_sign
    , ''                          as checkercode
    , ''                          as checkusername
    , ''                          as check_comcode
    , ''                          as checkdate
    , ''                          as licenseno
    , ''                          as damage_time
    , ''                          as gen_siu_flag
    , ''                          as gen_siu_time
    , ''                          as check_fraud_time
    , ''                          as check_fraud_flag
    , ''                          as rejected_flag
    , ''                          as check_frand_rulename
    , ''                          as check_frand_rl_money
    , ''                          as recancelflag
    , ''                          as scalper_score_810
    , ''                          as scalper_score_70
    , ''                          as scalper_time_810
    , ''                          as scalper_time_70
    , ''                          as scalper_rulename_70
    , ''                          as reduce_comp_no
    , ''                          as reduce_comp_result
    , ''                          as reduce_comp_audit_time
    , ''                          as reduce_comp_audit_usercode
    , ''                          as reduce_comp_money
    , ''                          as check_endtime
    , ''                          as check_phone_straight
    ,''                                       as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,''                                       as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    , ''                          as check_schedule_endtime
    , ''                          as check_schedule_phone_straight
    , ''                          as check_schedule_stint_endtime     -- '查勘_调度_任务结束时间 isphonestraight未限制'
    , ''                          as policy_comcode
    , ''                          as check_submit_app
    , ''                          as isdoautocompensate
    , ''                          as allcollecttime
    , ''                          as certa_af_rulename
    , ''                          as certa_af_num
    , ''                          as certa_af_sign
    , ''                          as certa_af_operate_time
    , ''                          as certa_usercode
    , ''                          as certa_username
    , ''                          as certa_comcode
    , ''                          as certa_date
    , max(a.operatetimeforhis)  as certa_fraud_time
    , '1'                       as certa_fraud_flag
    , substr(concat_ws('/',collect_set(b.rulename)), 0, 2000) as certa_frand_rulename
    , max(a.fraudrecovermoney)  as certa_frand_rl_money
    , ''                        as first_compensate_date
    ,''                                       as compensate_submit_app
    , ''                        as etl_stat_cd
    , ''                        as etl_sys_cd
    , ''                        as etl_job
    , ''                        as etl_src
    , ''                        as etl_inst_dttm
    , ''                        as etl_upd_dttm
from (select 
         registno --报案号
        ,caseflag
        ,operatetimeforhis
        ,fraudrecovermoney     --欺诈挽回金额
        ,row_number() over(partition by registno order by operatetimeforhis desc) rn
    from ch_zjc.clmbusi_prplfraudriskmain --理赔反欺诈风险标识主表
   where dml_type<>'D') a          --理赔反欺诈风险标识主表 
inner join ch_zjc.clmbusi_prplriskrespruleinfo b --反欺诈风险结果规则信息表 
    on b.registno = a.registno
where caseflag in ('1', '2')    --1欺诈,2疑似欺诈
    and b.nodetype = 'certa' --查勘 
    and b.dml_type <> 'D'
    and a.rn = 1
group by a.registno

"
# 风险审核一般调查数据
query_13="
select   t.registno              as   registno    
         ,t.createtime           as   createtime  
         ,t.endtime              as   endtime     
         ,t.tasktype             as   tasktype    
         ,t.inbox                as   inbox                                             
 from   (
          select  t1.registno             as   registno            
                  ,t1.createtime          as   createtime      
                  ,t1.endtime             as   endtime      
                  ,t1.tasktype            as   tasktype      
                  ,t1.inbox               as   inbox                 
            from  (
                   select  registno --报案号
                           ,createtime --任务创建时间
                           ,endtime --任务结束时间
                           ,tasktype --任务类型 分公司一级风险审核:branchriskaudit 风险审核SIU调查:riskauditsiusurvey 风险审核一般调查:riskauditnormalsurvey
                           ,inbox --任务处理人工号
                           ,row_number() over(partition by registno,tasktype order by createtime desc) rn --排序字段，取最新一条记录
                     from  ch_zjc.clmbusi_t_edf_task --工作流任务表
                    where  lower(tasktype) in ('branchriskaudit','riskauditsiusurvey','riskauditnormalsurvey') --分公司一级风险审核、风险审核SIU调查、风险审核一般调查
                      and  dml_type <> 'D'
                  ) t1 
          where  t1.rn = 1

          union 
          
          select t2.registno               as   registno       --报案号
                 ,t2.createtime            as   createtime     --任务创建时间
                 ,t2.endtime               as   endtime        --任务结束时间
                 ,t2.tasktype              as   tasktype       --任务类型
                 ,t2.inbox                 as   inbox          --任务处理人工号
           from  (
                  select registno --报案号
                         ,createtime --任务创建时间
                         ,endtime --任务结束时间
                         ,tasktype --任务类型 分公司一级风险审核:branchriskaudit 风险审核SIU调查:riskauditsiusurvey 风险审核一般调查:riskauditnormalsurvey
                         ,inbox --任务处理人工号
                         ,row_number() over(partition by registno,tasktype order by createtime desc) rn --排序字段，取最新一条记录
                   from  ch_zjc.clmbusi_t_edf_taskhis --工作流任务归档表
                  where  lower(tasktype) in ('branchriskaudit','riskauditsiusurvey','riskauditnormalsurvey') --分公司一级风险审核、风险审核SIU调查、风险审核一般调查
                    and  dml_type <> 'D'
                 ) t2
          where t2.rn = 1 ) t
"

query_14="
insert overwrite table ${owner_1}.tmp_claim_regist_base_info_20 
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype    --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno    --重开赔案次数
from ch_zjc.clmbusi_prplclaim a --立案表
left join (select b.registno 
             from ch_zjc.clmbusi_prplclaim b 
            where b.dml_type <> 'D' 
              and (b.endcasedate is null or b.endcasedate = '')) c 
       on a.registno = c.registno
   where a.dml_type <> 'D'
      and c.registno is null; 

insert overwrite table ${owner_1}.tmp_claim_regist_base_info_21 
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
  from ${owner_1}.tmp_claim_regist_base_info_20 a --整案结案
left join  (select b.registno
              from ${owner_1}.tmp_claim_regist_base_info_20 b
        inner join ( select c.registno
                       from ${owner_1}.tmp_claim_regist_base_info_20 c
                   group by c.registno
                      having count(c.registno) > 1
                    ) d 
                on b.registno = d.registno                
             where b.casetype not in ('0', '1', '3')
            ) b 
      on  a.registno = b.registno  --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
     where b.registno is null  
union
select a.registno --报案号
      ,a.claimno --立案号
      ,a.caseno --赔案号
      ,a.claimdate --立案日期
      ,a.sumclaim --总估损金额
      ,a.endcasedate --结案日期
      ,a.canceldate --注销/拒赔日期
      ,a.casetype --**注销/拒赔类型：0-注销、1-拒赔、2-正常、3-零结案、4-注销申请、5-拒赔申请、6-零结案申请
      ,a.recaseno --重开赔案次数
  from ${owner_1}.tmp_claim_regist_base_info_20 a --整案结案
 inner join  (select b.registno
               from ${owner_1}.tmp_claim_regist_base_info_20 b
         inner join ( select c.registno
                        from ${owner_1}.tmp_claim_regist_base_info_20 c
                    group by c.registno
                      having count(c.registno) = 1
                    ) d 
                 on b.registno = d.registno                
              where b.casetype  in ('0', '1', '3')
            ) b 
      on  a.registno = b.registno; --报案仅一个立案号
        

--2.3 剔除重开案件数据
insert overwrite table ${owner_1}.tmp_claim_regist_base_info_22
select a.registno --报案号
      ,a.claimno --立案号
      ,a.sumclaim --总估损金额
from ${owner_1}.tmp_claim_regist_base_info_21 a --整案结案
inner join  (select b.registno 
               from ${owner_1}.tmp_claim_regist_base_info_21 b 
              where (b.recaseno is null or b.recaseno = 0)) c 
        on a.registno = c.registno
    where a.casetype in ('0','1', '3')        
  group by a.registno 
           ,a.claimno 
           ,a.sumclaim;
                      
insert overwrite table ${table_tmp_12} 
select  t1.registno                 as registno       --报案号              
        ,max(t1.checkercode)        as checkercode    --查勘员工号
        ,max(t1.username)           as username       --查勘员姓名
        ,max(t1.mobile)             as mobile         --手机号
        ,max(t1.comcode)            as comcode        --查勘员归属机构代码
        ,max(t1.Estimt_Loss_amt)    as Estimt_Loss_amt  --总估损金额 
        ,max(t1.flag)               as flag           --是否立案（1 为立案）
  from  (
  select t1.registno       as   registno         
       ,''               as   checkercode    
       ,''               as   username       
       ,''               as   mobile         
       ,''               as   comcode        
       ,sum(t1.sumclaim) as   Estimt_Loss_amt
       ,'1'              as   flag  
  from ${owner_1}.tmp_claim_regist_base_info_22 t1 
group by registno
union all
 select  t3.registno               as   registno     --报案号                 
         ,t4.checkercode           as   checkercode  --查勘员工号
         ,t5.username              as   username     --查勘员姓名
         ,t5.mobile                as   mobile       --手机号
         ,t5.comcode               as   comcode      --查勘员归属机构代码
         ,''                       as   Estimt_Loss_amt  --总估损金额
         ,''                       as   flag         --是否立案（1 为立案）
   from  ch_zjc.clmbusi_prplaccidentcaserelated  t3   --事故案件关联信息表
inner join  ch_zjc.clmbusi_prplaccidentcheck t4 --事故查勘信息基本表
     on  t3.accidentno = t4.accidentno
inner join  ch_zjc.clmbusi_prpduser t5
     on  t4.checkercode = t5.usercode  
  where  t3.dml_type <> 'D'
    and  t4.dml_type <> 'D'
    and  t5.dml_type <> 'D'
        ) t1 
 group by t1.registno ;

"


# 2021-02-01  base_info改造，插入新临时表 
query_19="
select 
     registno                                                                    as registno                         --'案件号'
    ,max(endcasedate)                                                            as endcasedate                      --'最后结案日期 '
    ,max(claim_type)                                                             as claim_type                       --'立案的个数 1表示单个立案 2表示混合立案'
    ,max(endcase_cnt)                                                            as endcase_cnt                      --'已经结案件数   立案数'
    ,nvl(cast(max(endcase_money)       as decimal(22,9)),0)                      as endcase_money                    --'结案金额'
    ,case when max(endcase_status) = '1'  then '1' else '0' end                  as endcase_status                   --'结案状态 1 结案 0 未结案'
    ,substr(max(check_af_rulename), 0, 2000)                                     as check_af_rulename                --'查勘_反欺诈规则-5使用||进行拼接'
    ,max(check_af_num)                                                           as check_af_num                     --'查勘触发反欺诈次数'
    ,max(check_af_operate_time)                                                  as check_af_operate_time            --'查勘_反欺诈触发时间'
    ,case when max(check_af_sign) = '1'  then '1' else '0' end                   as check_af_sign                    --'查勘触发反欺诈规则状态1 触发0未触发'
    ,max(checkercode)                                                            as checkercode                      --'查勘人代码'
    ,max(checkusername)                                                          as checkusername                    --'查勘人姓名'
    ,max(check_comcode)                                                          as check_comcode                    --'查勘人归属机构代码'
    ,max(checkdate)                                                              as checkdate                        --'查勘日期'
    ,max(licenseno)                                                              as licenseno                        --'车牌号码'
    ,max(damage_time)                                                            as damage_time                      --'出险日期时间'
    ,max(gen_siu_flag)                                                           as gen_siu_flag                     --'发起一般调查或者SIU调查标识'
    ,max(gen_siu_time)                                                           as gen_siu_time                     --'发起一般调查或者SIU调查时间'
    ,max(check_fraud_time)                                                       as check_fraud_time                 --'欺诈发生时间'
    ,case when max(check_fraud_flag) = '1'  then '1' else '0' end                as check_fraud_flag                 --'欺诈标识1表示发生欺诈'
    ,max(rejected_flag)                                                          as rejected_flag                    --'拒赔标识'
    ,substr(max(check_frand_rulename), 0, 2000)                                  as check_frand_rulename             --'欺诈规则描述'
    ,nvl(cast(max(check_frand_rl_money) as decimal(22,9)),0)                     as check_frand_rl_money             --'欺诈挽回金额'
    ,max(recancelflag)                                                           as recancelflag                     --'重开标识 1重开0未重开'
    ,nvl(cast(max(scalper_score_810) as decimal(22,9)),0)                        as scalper_score_810                --'反嫁接风险数据模型评分_810'
    ,nvl(cast(max(scalper_score_70) as decimal(22,9)),0)                         as scalper_score_70                 --'反嫁接规则集评分_70'
    ,max(scalper_time_810)                                                       as scalper_time_810                 --'反嫁接风险数据模型评分_810_时间'
    ,max(scalper_time_70)                                                        as scalper_time_70                  --'反嫁接规则集评分_70_时间'
    ,substr(max(scalper_rulename_70), 0, 2000)                                   as scalper_rulename_70              --'反嫁接规则集评分_规则拼接字符串'
    ,max(reduce_comp_no)                                                         as reduce_comp_no                   --'降赔金_批次号reduce_compensation'
    ,max(reduce_comp_result)                                                     as reduce_comp_result               --'降赔金是否同意'
    ,max(reduce_comp_audit_time)                                                 as reduce_comp_audit_time           --'任务结束日期-降赔金审核通过时间'
    ,max(reduce_comp_audit_usercode)                                             as reduce_comp_audit_usercode       --'降赔金_个人队列 定损员代码'
    ,nvl(cast(max(reduce_comp_money) as decimal(22,9)),0)                        as reduce_comp_money                --'人伤反嫁接_降损金减少金额'
    ,max(check_endtime)                                                          as check_endtime                    --'查勘_任务结束时间'
    ,case when max(check_phone_straight) = '1'  then '1' else '0' end            as check_phone_straight             -- '查勘_是否电话直赔 0否 1是 线上案件成功率'
    ,max(check_endtime_survery)                                                  as check_endtime_survery            -- '查勘_任务结束时间 移动APP查勘使用率'
    ,case when max(check_phone_straight_survery) = '1'  then '1'  else '0' end   as check_phone_straight_survery     -- '查勘_是否电话直赔 0否 1是  移动APP查勘使用率'
    ,max(check_schedule_endtime)                                                 as check_schedule_endtime           --'查勘_调度_任务结束时间'
    ,case when max(check_schedule_phone_straight) = '1'  then '1' else '0' end   as check_schedule_phone_straight    --'查勘_调度_是否电话直赔 0否 1是 '
    ,max(check_schedule_stint_endtime)                                           as check_schedule_stint_endtime     --'查勘_调度_任务结束时间 isphonestraight未限制'
    ,max(policy_comcode)                                                         as policy_comcode                   --'承保机构代码'
    ,case when max(check_submit_app) = '1'  then '1'  else '0' end               as check_submit_app                 --'查勘使用APP提交_1是_空和0不是'
    ,case when max(isdoautocompensate) = '1'  then '1'  else '0' end             as isdoautocompensate               --'是否做自动理算:0 否、1 是'
    ,max(allcollecttime)                                                         as allcollecttime                   --'单证收集齐全时间'
    ,substr(max(certa_af_rulename),0,2000)                                       as certa_af_rulename                --'定损_反欺诈规则-5使用||进行拼接'
    ,max(certa_af_num)                                                           as certa_af_num                     --'定损触发反欺诈次数'
    ,case when max(certa_af_sign) = '1'  then '1' else '0' end                   as certa_af_sign                    --'定损触发反欺诈规则状态1 触发0未触发'
    ,max(certa_af_operate_time)                                                  as certa_af_operate_time            --'定损_反欺诈触发时间'
    ,max(certa_usercode)                                                         as certa_usercode                   --'定损人代码'
    ,max(certa_username)                                                         as certa_username                   --'定损人姓名'
    ,max(certa_comcode)                                                          as certa_comcode                    --'定损人归属机构代码'
    ,max(certa_date)                                                             as certa_date                       --'定损日期'
    ,max(certa_fraud_time)                                                       as certa_fraud_time                 --'定损_欺诈发生时间'
    ,case when max(certa_fraud_flag) = '1'  then '1' else '0' end                as certa_fraud_flag                 --'定损_欺诈标识1表示发生欺诈'
    ,substr(max(certa_frand_rulename),0,2000)                                    as certa_frand_rulename             --'定损_规则名称拼接'
    ,nvl(cast(max(certa_frand_rl_money) as decimal(22,9)),0)                     as certa_frand_rl_money             --'定损_欺诈挽回金额'
    ,max(first_compensate_date)                                                  as first_compensate_date            --'最早理算时间'
    ,case when max(compensate_submit_app) = '1'  then '1' else '0' end           as compensate_submit_app            -- '理算使用APP提交 1是 0否'
    ,'I'                                                                         as etl_stat_cd                 --数据状态代码
    ,''                                                                          as etl_sys_cd                  --数据来源系统代码
    ,'claim_regist_base_info.sh'                                                 as etl_job                     --Etl脚本名
    ,'prplfraudriskmain'                                                         as etl_src                     --源表名
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_inst_dttm               --记录插入时间
    ,date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')                      as etl_upd_dttm                --数据更新时间          
from ${table_tmp_1}
group by registno

" 

# 宽表-案件基本信息 字段融合到分区表
# table   ${owner_1}.claim_regist_base_info
query_20="
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table ${table} partition(part_zone='${part_zone}') 
   select  t1.registno                     
          ,t1.endcasedate                  
          ,t1.claim_type                   
          ,t1.endcase_cnt                  
          ,t1.endcase_money                
          ,t1.endcase_status               
          ,t1.check_af_rulename            
          ,t1.check_af_num                 
          ,t1.check_af_operate_time        
          ,t1.check_af_sign                
          ,t1.checkercode                  
          ,t1.checkusername                
          ,t1.check_comcode                
          ,t1.checkdate                    
          ,t1.licenseno                    
          ,t1.damage_time                  
          ,t1.gen_siu_flag                 
          ,t1.gen_siu_time                 
          ,t1.check_fraud_time             
          ,t1.check_fraud_flag             
          ,t1.rejected_flag                
          ,t1.check_frand_rulename         
          ,t1.check_frand_rl_money         
          ,t1.recancelflag                 
          ,t1.scalper_score_810            
          ,t1.scalper_score_70             
          ,t1.scalper_time_810             
          ,t1.scalper_time_70              
          ,t1.scalper_rulename_70          
          ,t1.reduce_comp_no               
          ,t1.reduce_comp_result           
          ,t1.reduce_comp_audit_time       
          ,t1.reduce_comp_audit_usercode   
          ,t1.reduce_comp_money            
          ,t1.check_endtime                
          ,t1.check_phone_straight         
          ,t1.check_endtime_survery        
          ,t1.check_phone_straight_survery 
          ,t1.check_schedule_endtime       
          ,t1.check_schedule_phone_straight
          ,t1.check_schedule_stint_endtime 
          ,t1.policy_comcode               
          ,t1.check_submit_app             
          ,t1.isdoautocompensate           
          ,t1.allcollecttime               
          ,t1.certa_af_rulename            
          ,t1.certa_af_num                 
          ,t1.certa_af_sign                
          ,t1.certa_af_operate_time        
          ,t1.certa_usercode               
          ,t1.certa_username               
          ,t1.certa_comcode                
          ,t1.certa_date                   
          ,t1.certa_fraud_time             
          ,t1.certa_fraud_flag             
          ,t1.certa_frand_rulename         
          ,t1.certa_frand_rl_money         
          ,t1.first_compensate_date        
          ,t1.compensate_submit_app 
          ,t2.mobile                     as Chk_Emp_Phone        --'查勘员工电话'       -- 20210201 新增
          ,t2.flag                       as Claim_Ind            --'是否是注销、拒赔、零结案件(1为是)'  -- 20210201 新增
          ,t2.Estimt_Loss_amt            as Estimt_Loss_amt      --'总估损金额'           
          ,t3.check_schedule_stint_endtime_new
          ,t1.etl_stat_cd                  
          ,t1.etl_sys_cd                   
          ,t1.etl_job                      
          ,t1.etl_src                      
          ,t1.etl_inst_dttm                
          ,t1.etl_upd_dttm                 
          
     from ${table_tmp_19} t1
left join ${table_tmp_12} t2
       on t1.registno = t2.registno
left join ${table_tmp_13} t3
       on t1.registno = t3.registno      

"



#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

装配QUERY到SP函数
Shlog "INFO" "query_4-插入字段-案件号  查勘_反欺诈规则  查勘触发反欺诈次数 查勘触发反欺诈规则状态1 查勘_反欺诈触发时间 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号  查勘人 查勘人姓名 查勘人机构 查勘时间 车牌号 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号 是否发起一般调查+SIU调查 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号 欺诈标记+SIU调查 到临时表"   ${logfile}
Insert_Overwrite "${query_4}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-插入字段-案件号 拒赔标记 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号 找到那些案件发生过重开 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号 反嫁接风险数据模型评分>810 到临时表"   ${logfile}
Shlog "INFO" "        插入字段-案件号 反嫁接规则集评分>70 到临时表"   ${logfile}
Insert_Append "${query_5}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-插入字段-案件号 查勘结束时间 线上案件成功率 到临时中间表"   ${logfile}
Insert_Overwrite "${query_6}" "${table_tmp_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_7-插入字段-案件号 查勘结束时间 移动APP查勘使用率 到临时中间表"   ${logfile}
Insert_Overwrite "${query_7}" "${table_tmp_9}" "${logfile}" "${source_para}"

Shlog "INFO" "query_8-插入字段-案件号 查勘结束时间-是否电话直接赔付 到临时表"   ${logfile}
Insert_Append "${query_8}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_9-插入字段-案件号 查勘调度时间 到临时中间表"   ${logfile}
Insert_Overwrite "${query_9}" "${table_tmp_5}" "${logfile}" "${source_para}"

Shlog "INFO" "query_10-插入字段-案件号 查勘调度时间 到临时中间表"   ${logfile}
Insert_Overwrite "${query_10}" "${table_tmp_8}" "${logfile}" "${source_para}"

Shlog "INFO" "query_21-插入字段-案件号 查勘调度时间 到临时中间表"   ${logfile}
Insert_Overwrite "${query_21}" "${table_tmp_13}" "${logfile}" "${source_para}"


Shlog "INFO" "query_11-插入字段-案件号 查勘_任务调度结束时间 承保机构代码 查勘使用APP提交 自动理算标记 单证收集完成时间  理算使用APP提交 到临时表"   ${logfile}
Insert_Append "${query_11}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_12-插入字段-案件号 理算时间 触发时间 定损信息 欺诈标记 到临时表"   ${logfile}
Insert_Append "${query_12}" "${table_tmp_1}" "${logfile}" "${source_para}"

# 2021-02-01 base_info 新增风险审核一般调查数据 到临时表
Shlog "INFO" "query_13-插入风险审核一般调查数据 到临时表"   ${logfile}
Insert_Overwrite "${query_13}" "${table_tmp_11}" "${logfile}" "${source_para}"

# 2021-02-01 base_info 新增风险审核基础数据 到临时表
Shlog "INFO" "query_14-插入风险审核基础数据 到临时表"   ${logfile}
Insert_Partition "${query_14}" "${logfile}" "${table_tmp_12}" "${source_para}"

# 2021-02-01 base_info 新增临时表
Shlog "INFO" "query_19-插入宽表-案件基本信息 字段融合 到临时中间表"   ${logfile}
Insert_Overwrite "${query_19}" "${table_tmp_19}" "${logfile}" "${source_para}"

Shlog "INFO" "query_20-宽表-案件基本信息 字段融合到分区表"   ${logfile}
Insert_Partition "${query_20}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_REGIST_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-案件基本信息-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


