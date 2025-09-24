h CLAIM_BRDPAR_BASE_INFO_02.sh -s 2021-01-18 -e 2021-01-19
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
table_tmp_1="${owner_1}.TMP_CLAIM_BRDPAR_BASE_INFO_02_01"
table_tmp_2="${owner_1}.TMP_CLAIM_BRDPAR_BASE_INFO_02_02"
table="${owner_1}.CLAIM_BRDPAR_BASE_INFO_02"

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



#插入报价时效临时表
query_0="
      select   t1.ccicinquiryno --大地询价单号
               ,t1.inquiryno --外部询价单号  
               ,t1.platformid --平台id
               ,t1.operateTimeforhis --报价任务回复时间 
               ,t2.inserttimeforhis  ---- 报价任务成功发送时间     
               ,t4.lossapprovalcode --定损员代码
               ,t5.comcode -- 定损员归属机构代码 
        from   (select  ccicinquiryno
                        ,inquiryno
                        ,platformid
                        ,operateTimeforhis
                  from  ch_zjc.clmbusi_prplreceptioninquiryinfo a
                 where  dml_type <> 'D'
              group by  ccicinquiryno,inquiryno,platformid,operateTimeforhis
               )  t1 --询价返回信息表
  inner join  (select  ccicinquiryno
                       ,platformid
                       ,inserttimeforhis 
                 from  ch_zjc.clmbusi_prplsentInquiryInfo a 
                where  dml_type <> 'D'
                  and  status ='0'  --成功发送
             group by  ccicinquiryno
                       ,platformid
                       ,inserttimeforhis 
              ) t2 --询价信息发送表
          on  t1.ccicinquiryno = t2.ccicinquiryno
         and  t1.platformid = t2.platformid
   left join  (select  lossapprovalid
                       ,inquiryno
                 from ch_zjc.clmbusi_prplcarcomponent a
             group by lossapprovalid,inquiryno 
              ) t3 --换件项目清单表
          on  t3.inquiryno = t1.ccicinquiryno
   left join  ch_zjc.clmbusi_prplcarlossapproval t4 --理赔涉案车辆标的定核损任务主表
          on  t3.lossapprovalid = t4.lossapprovalid
   left join  ch_zjc.clmbusi_prpduser t5 
          on  t4.lossapprovalcode =t5.usercode
       where  nvl(t1.operateTimeforhis,'')<>''
         and  to_date(t2.inserttimeforhis) between concat(from_unixtime(unix_timestamp(),'yyyy-MM'),'-01')  and to_date(current_timestamp())
   
"
#插入 配件商 临时表
query_1="
    select  t1.autodistributorcode   -- 汽配商代码
               ,t1.autodistributorname  -- 汽配商名称
               ,t1.supplyscopecode      -- 供货范围
         from  ch_zjc.clmbusi_prpdautodistributor  t1  --汽配商信息表
   inner join  (select sellerid,ccicinquiryno 
                  from ch_zjc.clmbusi_prplreceptioninquiryinfo --询价信息返回表
                 where nvl(sellerid,'')<>''
              group by sellerid,ccicinquiryno
               )  t2
           on t1.autodistributorcode = t2.sellerid
   inner join (select  lossapprovalid,inquiryno
                 from  ch_zjc.clmbusi_prplcarcomponenttrack
                where  dml_type<>'D'
                  and  nvl(dml_type,'')<>''
                  and  nvl(lossapprovalid,'')<>''
                  and  nvl(inquiryno,'')<>''
             group by  lossapprovalid,inquiryno
              )  t3 --将prplcarcomponenttrack表根据lossapprovalid,inquiryno去重
          on  t3.inquiryno = t2.ccicinquiryno
  inner join  ch_zjc.clmbusi_prplcarlossapproval t4 --理赔涉案车辆标的 定核损任务主表
          on  t3.lossapprovalid=t4.lossapprovalid
       where  t4.verifyflag in ('1', '3') -- 核损标志：--核损标志(0初始值/1通过/2不通过/3自动核损通过/8已经被核损过/9待核损)
         and  t4.dml_type<>'D'
         and  t1.cooperationstatus='1' 
         and  t1.dml_type<>'D'
    group by  t1.autodistributorcode 
              ,t1.autodistributorname
              ,t1.supplyscopecode
"


# 插入 品牌配件基本信息目标表
query_2="
alter table ${table} drop if exists partition(part_zone='${part_zone}');
alter table ${table} add if not exists partition(part_zone='${part_zone}');
insert overwrite table  ${table} partition(part_zone='${part_zone}') 
       select   t1.id
               ,t1.lossapprovalid    --定损单号
               ,t1.inquiryno         --询价单号
               ,t1.partstandardcode  --配件代码
               ,t1.sumdefloss        --总定损金额
               ,t1.sumveriloss       --核损总金额,直供金额取该字段 
               ,t1.refprice1         --4s金额 
               ,t1.quantity          --换件数量
               ,t1.chgcompset        --换件价格方案,1:厂方指导价,2:品牌价,3:原厂价,0和4:适用价
               ,t1.directbuyflag     --直供标识,1为是
               ,t6.registno          --报案号
               ,t2.sumverifyloss     --总核损金额
               ,case when t2.modelcategorycode in ('ENG', 'NPST', 'NPTR', 'PIC', 'SEM', 'STR', 'TRA', 'TRU','DDCX') 
                     then '1'         --特货类
                     when t2.modelcategorycode in ('BUS', 'MBS', 'NPBS') 
                     then '2'         --客车类
                     when t2.modelcategorycode in ('HAT', 'HTB', 'MPV', 'MTC', 'NPPV', 'SED', 'SUV', 'WAG') 
                     then '3'         --轿车类
                     else '0'         --其他
                 end  as vehicle      --车辆类型
               ,t2.verifyflag         --核损通过标记,1,3标识核损通过
               ,t2.lossapprovalcode   --定损员工号
               ,t2.verifyfinaldate    --核损通过时间
               ,t5.comcode            --归属机构代码
               ,cast('I' as string )                                                      as  etl_stat_cd    --数据状态代码
               ,cast(''  as string )                                                      as  etl_sys_cd     --数据来源系统代码
               ,cast('claim_brdpar_base_info_02.sh' as string )                           as  etl_job       -- Etl脚本名  
               ,cast(''  as string )                                                      as  etl_src       -- 源表名 
               ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string )   as  etl_inst_dttm --记录插入时间
               ,cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss') as string )   as  etl_upd_dttm  --数据更新时间
        from   (select  id
                        ,lossapprovalid
                        ,inquiryno
                        ,partstandardcode
                        ,sumdefloss
                        ,sumveriloss
                        ,refprice1
                        ,quantity
                        ,chgcompset
                        ,directbuyflag
                        ,itemid
                        ,functype
                        ,row_number() over(partition by lossapprovalid,inquiryno,partstandardcode order by datainserttime desc )  as rn
                  from  ch_zjc.clmbusi_prplcarcomponenttrack   --理赔涉案车辆标的换件项目清单轨迹表
                 where  dml_type<>'D'
                   and  functype = 'CarOffer'
                   and  inquiryno is not null
               ) t1
  inner join  ch_zjc.clmbusi_prplcarlossapproval t2  --理赔涉案车辆标的定核损任务主表
          on  t1.lossapprovalid = t2.lossapprovalid
  inner join  ch_zjc.clmbusi_t_edf_task t3 --工作流任务表
          on  t1.inquiryno = t3.taskid 
  inner join  (select  ccicinquiryno 
                 from  ch_zjc.clmbusi_prplsentinquiryinfo  --询价信息发送表
                where  dml_type <> 'D'
             group by  ccicinquiryno
              ) t4 
          on  t1.inquiryno = t4.ccicinquiryno
   left join  ch_zjc.clmbusi_prpduser t5  --员工代码表
          on  t2.lossapprovalcode = t5.usercode
   left join  ch_zjc.clmbusi_prplclaimlossitems t6 --案件与损失标的关联关系表
          on  t1.itemid = t6.itemid
       where  t2.dml_type <> 'D'
         and  t3.dml_type <> 'D'
         and  to_date(t2.verifyfinaldate) between concat(from_unixtime(unix_timestamp(),'yyyy-MM'),'-01')  and to_date(current_timestamp())
         and  t1.rn = 1
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数
Shlog "INFO" "query_0-报价时效数据 到临时表"   ${logfile}
Insert_Overwrite "${query_0}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_1-插入配件商数据 到临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-宽表-品牌配件基本信息-融合字段到分区表"   ${logfile}
Insert_Partition "${query_2}" "${logfile}" "${table}" "${source_para}"
Shlog "INFO" "CLAIM_BRDPAR_BASE_INFO_02.sh"   ${logfile}
Shlog "INFO" "宽表-品牌配件基本信息-融合字段到分区表"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"


endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


