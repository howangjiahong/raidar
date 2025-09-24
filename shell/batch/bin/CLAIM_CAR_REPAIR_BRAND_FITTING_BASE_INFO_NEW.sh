
#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh --CLAIM_BRAND_BASE_INFO.sh
#脚本功能:      宽表-品牌金额-宽表生成逻辑
#编写人  :      panwei
#编写日期:      2021-04-28
#修改记录:
# sh CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh -s 2021-04-27 -e 2021-04-28 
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
table="${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01"
table_tmp_1="${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_02"
table_tmp_2="${owner_1}.CLAIM_REPORT_BASE_INFO_01"
table_tmp_3="${owner_1}.TMP_CLAIM_REPORT_BASE_INFO_02"
table_tmp_4="${owner_1}.CLAIM_QUOTED_PRICE_INFO_01"
#table_tmp_4="${owner_1}.claim_auto_parts_supplier_info_1"
table_tmp_5="${owner_1}.CLAIM_AUTO_PARTS_SUPPLIER_INFO_01"
table_tmp_6="${owner_1}.TMP_CLAIM_CAR_REPAIR_RESULT_01"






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
alter table ${table} add if not exists partition(part_zone='${part_zone}');  -- lm_tmp_parts_list_0425
insert overwrite table ${table} partition(part_zone='${part_zone}')
select prplcarcomponent.id,                                                                   
        prplcarcomponent.lossapprovalid, --定损单号                                           
        prplcarcomponent.inquiryno, --询价单号                                                
        prplcarcomponent.sumdefloss,  --总定损金额                                            
        prplcarcomponent.upperlimitprice , -- 平安4s价格                                      
        prplcarcomponent.reFunitPrice , --平安参考价                                          
        prplcarcomponent.refprice1, --4s金额                                                  
        prplcarcomponent.quantity,  --换件数量                                                
        prplcarcomponent.chgcompset, --换件价格方案,1:厂方指导价,2:品牌价,3:原厂价,0和4:适用价
        prplcarcomponent.directbuyflag, --直供标识,1为是                                      
        prplclaimlossitems.itemid,                                                            
        prplclaimlossitems.registno, --报案号                                                 
        case                                                                                  
        when prplcarlossapproval.modelcategorycode in                                         
             ('ENG', 'NPST', 'NPTR', 'PIC', 'SEM', 'STR', 'TRA', 'TRU','DDCX') then           
         '1' --特货类                                                                         
        when prplcarlossapproval.modelcategorycode in ('BUS', 'MBS', 'NPBS') then             
         '2' --客车类                                                                         
        when prplcarlossapproval.modelcategorycode in                                            
             ('HAT', 'HTB', 'MPV', 'MTC', 'NPPV', 'SED', 'SUV', 'WAG') then                      
         '3' --轿车类                                                                            
        else '0' --其他                                                                          
        end as vehicle, --车辆类型                                                               
        prplcarlossapproval.verifyenddate, --核损通过时间                                        
        prplcarlossapproval.lossapprovalcode, --定损员工号                                       
        t2.sellerID,    --汽配商代码                                                             
        t2.sellerName,    --汽配商名称                                                           
        prpduser.comcode, --归属机构代码                                                         
        prpduser.username, -- 定损员名称  /* 2021-03-10 淼姐需求变更,主题表新增字段 */           
        prplcar.actuallicenseno, --车牌号 /* 2021-03-10 淼姐需求变更,主题表新增字段 */           
        prplcarcomponent.partstandard,       -- 配件名称                                         
        prplcarcomponent.partstandardcode,   --配件代码
        prplcarcomponent.locprice3,           --品牌价           /* 2021-05-27 淼姐需求变更,主题表新增字段 */ 
        prplcarcomponent.unitprice,           --定损单价         /* 2021-05-27 淼姐需求变更,主题表新增字段 */ 
        prplcarcomponent.systemcompcode,      --配件唯一编号     /* 2021-05-27 淼姐需求变更,主题表新增字段 */ 
        t2.ccicinquiryno,                     --大地询价单号    /* 2021-005-27 淼姐需求变更,主题表新增字段 */
       'I',
       '',
       'CLAIM_REPORT_BASE_INFO.sh',
       'ch_zjc.clmbusi_prplcarcomponenttrack',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
  from ch_zjc.clmbusi_prplcarcomponent prplcarcomponent  --换件清单表
 inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval  --理赔涉案车辆标的定核损任务主表
    on prplcarcomponent.lossapprovalid = prplcarlossapproval.lossapprovalid
 inner join ch_zjc.clmbusi_prplclaimlossitems  prplclaimlossitems  --案件与损失标的关联关系表
    on prplclaimlossitems.itemid = prplcarlossapproval.itemid
 inner join ch_zjc.clmbusi_prpduser prpduser  --员工代码表
    on prpduser.usercode = prplcarlossapproval.lossapprovalcode
 inner join ch_zjc.clmbusi_prplrepairchannel  prplrepairchannel  --理赔涉案车辆标的送修渠道表
    on prplrepairchannel.itemid=prplcarlossapproval.itemid
 inner join ch_zjc.clmbusi_prplcar prplcar  --理赔涉案车辆标的基本信息
    on  prplcar.itemid=prplcarcomponent.itemid
  left join (select sellerid,sellerName,ccicinquiryno 
               from ch_zjc.clmbusi_prplreceptioninquiryinfo --询价信息返回表
              where nvl(sellerid,'')<>'' 
                and dml_type<>'D'
           group by sellerid,sellerName,ccicinquiryno   
             ) t2
    on prplcarcomponent.inquiryno = t2.ccicinquiryno
 where prplcarcomponent.dml_type<>'D'
   and prplcarlossapproval.dml_type<>'D'
   and prplclaimlossitems.dml_type<>'D'
   and prpduser.dml_type<>'D'
   and prplrepairchannel.dml_type<>'D'
   and prplcar.dml_type<>'D'
   and prplcarcomponent.directbuyflag='1'

"

query_1="                                                                     --lm_tmp_fyi_name_yy
select      distinct
                p.lossapprovalid,      --定损单号
                p.inquiryno,           --询价单号
                h.registno,            --报案号
                t.lossapprovalenddate, --定损结束日期
                p.partstandardcode,    --配件标准代码
                p.partstandard,        --配件标准名称
               -- t.lossapprovalcode,    --定损人员代码
               -- t.lossapprovalname,    --定损人员名称
               -- h.vfield36, 
               -- p.directbuyflag,       --直供标识
               rt.ispick,              --是否采用
               st.typename,            --汽配商名称
               rt.sellername,          --商家名称
               st.typecode,
               --ls.orderstatus,         --预订单状态
                p.inputtime              
          from ch_zjc.clmbusi_prplcarcomponenttrack p  --理赔涉案车辆标的换件项目清单轨迹表
         inner join ch_zjc.clmbusi_prplcarlossapproval t  --理赔涉案车辆标的定核损任务主表
            on p.lossapprovalid = t.lossapprovalid
         inner join ch_zjc.clmbusi_t_edf_task h    --任务表
            on h.taskid = p.inquiryno
         inner join ch_zjc.clmbusi_prplsentinquiryinfo sy  --询价发送信息表
            on h.taskid = sy.ccicinquiryno 
         inner join ch_zjc.clmbusi_prpduser du
            on du.usercode = h.inbox
         inner join ch_zjc.clmbusi_t_s_type st
         on st.typecode = sy.platformid
         and st.typegroupid = '84B063015D42032CE0530A015846C17F'
          left join ch_zjc.clmbusi_prplcarparts cp   --询价配件信息表
            on cp.ccicinquiryno = p.inquiryno  
           and cp.ccicpartinquiryid = p.systemcompcode
           and sy.platformid = cp.platformid
           and cp.dml_type<>'D'
          left join ch_zjc.clmbusi_prplreceptioninquiryinfo rt  --询价返回信息表
            on p.inquiryno = rt.ccicinquiryno
           and rt.platformid = sy.platformid
           and rt.dml_type<>'D'  
            left join ch_zjc.clmbusi_prplLogisticsInfo ls  --物流信息表
            on p.inquiryno=ls.ccicinquiryno
            and ls.dml_type<>'D'
         where p.inquiryno is not null  --询价单号
         --  and p.inputtime >= '2021-03-01'
         --  and p.inputtime <= '2021-03-31'
           and p.functype = 'CarOffer'
           and p.dml_type<>'D'
           and t.dml_type<>'D'
           and h.dml_type<>'D'
           and sy.dml_type<>'D'
           and du.dml_type<>'D'
           and st.dml_type<>'D'
"

query_6="

select a.systemcompcode     
       ,a.Regist_No          
       ,a.Loss_Aprv_No       
       ,a.Inquiry_No         
       ,a.partstandardcode   
       ,a.partstandard       
       ,b.ispick             
       ,a.Sum_Loss_Apprv_Amt 
       ,a.Veh_Kind_Cd        
       ,a.username           
       ,a.actuallicenseno    
       ,a.Emp_Org_No         
       ,a.Safe_4s_Amt        
       ,a.Chg_Part_Quantity  
       ,a.Chg_Part_Price_Plan
       ,a.Directbuy_Ind      
       ,case when b.typename = '微信' 
             then b.sellername
             else b.typename
         end as typename           
       ,a.Aprv_Ed_Dttm       
       ,b.inputtime          

  from ${owner_1}.CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_01 a
  left join ${owner_1}.Tmp_CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO_02 b
         on trim(a.Inquiry_No) = trim(b.inquiryno)
        and trim(a.partstandardcode) = trim(b.partstandardcode)
        and trim(a.partstandard) = trim(b.partstandard)





"


#供报供转化率分母使用
query_2="
 select prplcarcomponenttrack.id,
        prplcarcomponenttrack.lossapprovalid, --定损单号
        prplcarcomponenttrack.inquiryno, --询价单号
        prplcarcomponenttrack.partstandardcode,  --配件代码
        prplcarcomponenttrack.sumdefloss,       --总定损金额
        prplcarcomponenttrack.sumveriloss,     --核损总金额,直供金额取该字段 
        prplcarcomponenttrack.refprice1,       --4s金额 
        prplcarcomponenttrack.chgcompset, --换件价格方案,1:厂方指导价,2:品牌价,3:原厂价,0和4:适用价
        prplcarcomponenttrack.quantity,  --换件数量
        prplcarcomponenttrack.directbuyflag, --直供标识,1为是     
        prplcarcomponenttrack.itemid,
        prplcarcomponenttrack.locprice3,   --品牌价
        prplclaimlossitems.registno, --报案号
        prplcarlossapproval.sumverifyloss,  --总核损金额
        case
        when prplcarlossapproval.modelcategorycode in
             ('ENG', 'NPST', 'NPTR', 'PIC', 'SEM', 'STR', 'TRA', 'TRU','DDCX') then
         '1' --特货类
        when prplcarlossapproval.modelcategorycode in ('BUS', 'MBS', 'NPBS') then
         '2' --客车类
        when prplcarlossapproval.modelcategorycode in
             ('HAT', 'HTB', 'MPV', 'MTC', 'NPPV', 'SED', 'SUV', 'WAG') then
         '3' --轿车类
        else '0' --其他
        end as vehicle,
        prplcarlossapproval.verifyflag,  --核损通过标记,1,3标识核损通过
        prplcarlossapproval.verifyenddate, --最终核损完成日期 /* 2021-03-15 淼姐需求变更*/
        prplcarlossapproval.lossapprovalcode, --定损员工号
        prpduser.comcode, --归属机构代码
       'I',
       '',
       'CLAIM_REPORT_BASE_INFO.sh',
       'ch_zjc.clmbusi_prplcarcomponenttrack',
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
   from (select id,lossapprovalid,inquiryno,partstandardcode,sumdefloss,sumveriloss
               ,refprice1,quantity,chgcompset,directbuyflag,itemid,functype,locprice3,row_number() over(partition by lossapprovalid,inquiryno,partstandardcode order by datainserttime desc )  as nn 
                  from ch_zjc.clmbusi_prplcarcomponenttrack   --理赔涉案车辆标的换件项目清单轨迹表
                 where dml_type<>'D'
                 and functype = 'CarOffer'
                 and inquiryno is not null
               ) prplcarcomponenttrack
  inner join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval  --理赔涉案车辆标的定核损任务主表
     on prplcarcomponenttrack.lossapprovalid = prplcarlossapproval.lossapprovalid
  inner join ch_zjc.clmbusi_t_edf_task t_edf_task --工作流任务表
     on prplcarcomponenttrack.inquiryno = t_edf_task.taskid 
  inner join (select distinct ccicinquiryno 
                from ch_zjc.clmbusi_prplsentinquiryinfo  --询价信息发送表
                where dml_type <> 'D'
             ) prplsentinquiryinfo 
     on prplcarcomponenttrack.inquiryno = prplsentinquiryinfo.ccicinquiryno
   left join  ch_zjc.clmbusi_prpduser prpduser  --员工代码表
     on prplcarlossapproval.lossapprovalcode = prpduser.usercode
   left join ch_zjc.clmbusi_prplclaimlossitems prplclaimlossitems --案件与损失标的关联关系表
     on prplcarcomponenttrack.itemid = prplclaimlossitems.itemid
--   left join ch_zjc.clmbusi_prplcarparts prplcarparts  --询价配件信息表
--     on prplcarparts.ccicinquiryno = prplcarcomponenttrack.inquiryno
  where prplcarlossapproval.dml_type <> 'D'
    and t_edf_task.dml_type <> 'D'
    --and prplclaimlossitems.registno ='RDFA320190000015665956'
   -- and to_date(prplcarlossapproval.verifyenddate) between '2021-03-01' and '2021-03-31'  --最终核损完成日期
    and prplcarcomponenttrack.nn = 1

"

#供报供转化率分母使用
query_3="
select          p.id,  
                p.lossapprovalid,  --定损单号
                p.inquiryno,  --询价单号
                h.registno,  --报案号
                t.lossapprovalenddate, --定损结束日期
                p.partstandardcode, --配件标准代码
                p.partstandard,  --配件标准名称
                t.lossapprovalcode,  --定损人员代码
                t.lossapprovalname,   --定损人员名称
                h.vfield36, 
                p.directbuyflag,  --直供标识
               rt.ispick,  --是否采用
               st.typename,  --汽配商名称
               rt.sellername,  --商家名称
               st.typecode,
               ls.orderstatus,  ---预订单状态
                p.inputtime
          from ch_zjc.clmbusi_prplcarcomponenttrack p  --理赔涉案车辆标的换件项目清单轨迹表
         inner join ch_zjc.clmbusi_prplcarlossapproval t  --理赔涉案车辆标的定核损任务主表
            on p.lossapprovalid = t.lossapprovalid
         inner join ch_zjc.clmbusi_t_edf_task h    --任务表
            on h.taskid = p.inquiryno
         inner join ch_zjc.clmbusi_prplsentinquiryinfo sy  --询价发送信息表
            on h.taskid = sy.ccicinquiryno 
         inner join ch_zjc.clmbusi_prpduser du
            on du.usercode = h.inbox
         inner join ch_zjc.clmbusi_t_s_type st
         on st.typecode = sy.platformid
         and st.typegroupid = '84B063015D42032CE0530A015846C17F'
          left join ch_zjc.clmbusi_prplcarparts cp   --询价配件信息表
            on cp.ccicinquiryno = p.inquiryno  
           and cp.ccicpartinquiryid = p.systemcompcode
           and sy.platformid = cp.platformid
           and cp.dml_type<>'D'
          left join ch_zjc.clmbusi_prplreceptioninquiryinfo rt  --询价返回信息表
            on p.inquiryno = rt.ccicinquiryno
           and rt.platformid = sy.platformid
           and rt.dml_type<>'D'  
            left join ch_zjc.clmbusi_prplLogisticsInfo ls  --物流信息表
            on p.inquiryno=ls.ccicinquiryno
            and ls.dml_type<>'D'
         where p.inquiryno is not null  --询价单号
        --    and p.inputtime >= '2021-03-01'
        --    and p.inputtime <= '2021-03-31'
           and p.functype = 'CarOffer'
           and p.dml_type<>'D'
           and t.dml_type<>'D'
           and h.dml_type<>'D'
           and sy.dml_type<>'D'
           and du.dml_type<>'D'
           and st.dml_type<>'D'   
"


#select prplreceptioninquiryinfo.inquiryno, --外部询价单号  
#       prplreceptioninquiryinfo.ccicinquiryno, --大地询价单号
#       prplreceptioninquiryinfo.platformid, --平台id
#       prplsentInquiryInfo.inserttimeforhis , ---- 报价任务成功发送时间
#       prplreceptioninquiryinfo.operateTimeforhis, --报价任务回复时间 
#       prplcarlossapproval.lossapprovalcode, --定损员代码
#       prpduser.comcode, -- 定损员归属机构代码
#       'I',
#       '',
#       'CLAIM_REPORT_BASE_INFO.sh',
#       'ch_zjc.clmbusi_prplcarcomponenttrack',
#       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
#       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string) 
#  from (select distinct ccicinquiryno,inquiryno,platformid,operateTimeforhis
#          from ch_zjc.clmbusi_prplreceptioninquiryinfo a
#         where dml_type <> 'D'
#       ) prplreceptioninquiryinfo --询价返回信息表
# inner join (select distinct ccicinquiryno,
#                             platformid,
#                             inserttimeforhis 
#               from ch_zjc.clmbusi_prplsentInquiryInfo a 
#              where dml_type <> 'D'
#                and status ='0'  --成功发送
#             ) prplsentInquiryInfo --询价信息发送表
#    on prplreceptioninquiryinfo.ccicinquiryno = prplsentInquiryInfo.ccicinquiryno
#   and prplreceptioninquiryinfo.platformid = prplsentInquiryInfo.platformid
# left join (select distinct lossapprovalid,inquiryno
#               from ch_zjc.clmbusi_prplcarcomponent a) prplcarcomponent --换件项目清单表
#    on prplcarcomponent.inquiryno = prplreceptioninquiryinfo.ccicinquiryno
# left join ch_zjc.clmbusi_prplcarlossapproval prplcarlossapproval --理赔涉案车辆标的定核损任务主表
#    on prplcarcomponent.lossapprovalid = prplcarlossapproval.lossapprovalid
# left join ch_zjc.clmbusi_prpduser prpduser 
#    on prplcarlossapproval.lossapprovalcode =prpduser.usercode
# where  nvl(prplreceptioninquiryinfo.operateTimeforhis,'')<>'' 
#
#
# 2021-03-15 淼姐需求变更,CLAIM_QUOTED_PRICE_INFO 表逻辑变更  报价时效

query_4="
select     
               p.lossapprovalid,                 --定损单号
               p.inquiryno,                      --询价单号
               h.registno,                       --报案号
               h.createtime,                     --任务创建时间
               h.endtime,                        --任务结束时间
              cp.inserttimeforhis as quotedate,  --插入时间
               t.lossapprovalcomcode,            --定损员归属机构
              st.typename,                       --汽配商名称
              rt.sellername,                     --商家名称
              ls.orderstatus,                    ---预订单状态
               case when st.typename='微信' then rt.sellername else st.typename end as typename_s,
               p.inputtime
          from ch_zjc.clmbusi_prplcarcomponenttrack p  --理赔涉案车辆标的换件项目清单轨迹表
         inner join ch_zjc.clmbusi_prplcarlossapproval t  --理赔涉案车辆标的定核损任务主表
            on p.lossapprovalid = t.lossapprovalid
         inner join ch_zjc.clmbusi_t_edf_task h    --任务表
            on h.taskid = p.inquiryno
         inner join ch_zjc.clmbusi_prplsentinquiryinfo sy  --询价发送信息表
            on h.taskid = sy.ccicinquiryno 
         inner join ch_zjc.clmbusi_prpduser du
            on du.usercode = h.inbox
         inner join ch_zjc.clmbusi_t_s_type st
         on st.typecode = sy.platformid
         and st.typegroupid = '84B063015D42032CE0530A015846C17F'
          left join ch_zjc.clmbusi_prplcarparts cp   --询价配件信息表
            on cp.ccicinquiryno = p.inquiryno  
           and cp.ccicpartinquiryid = p.systemcompcode
           and sy.platformid = cp.platformid
           and cp.dml_type<>'D'
          left join ch_zjc.clmbusi_prplreceptioninquiryinfo rt  --询价返回信息表
            on p.inquiryno = rt.ccicinquiryno
           and rt.platformid = sy.platformid
           and rt.dml_type<>'D'  
            left join ch_zjc.clmbusi_prplLogisticsInfo ls  --物流信息表
            on p.inquiryno=ls.ccicinquiryno
            and ls.dml_type<>'D'
         where p.inquiryno is not null  --询价单号
        --   and to_date(p.inputtime) between '2021-03-01' and '2021-03-31'
           and p.functype = 'CarOffer'
           and p.dml_type<>'D'
           and t.dml_type<>'D'
           and h.dml_type<>'D'
           and sy.dml_type<>'D'
           and du.dml_type<>'D'
           and st.dml_type<>'D'
"

query_5="
select distinct 
       prpdautodistributor.autodistributorcode,
       prpdautodistributor.autodistributorname,
       prpdautodistributor.supplyscopecode,
       prpdautodistributor.cooperationstatus
from ch_zjc.clmbusi_prpdautodistributor prpdautodistributor --汽配商信息表
where prpdautodistributor.dml_type<>'D'
  and autodistributorcode<>'PJ3401000000001'
"







# 插入分区宽表
#query_7="
#select Auto_parts_supplier_code,  --汽配商代码
#       Auto_parts_supplier_name,  --汽配商名称
#       supplyscopecode1,     --供货范围
#       'I',
#       '',
#       'CLAIM_AUTO_PARTS_SUPPLIER_INFO.sh',
#       'ch_zjc.clmbusi_prpdautodistributor',
#       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string),
#       cast(date_format(current_timestamp(),'yyyy-MM-dd HH:mm:ss')as string)
# from  ${table_tmp_3}  --汽配商信息表
# lateral view explode(split(Supply_scope,',')) t as supplyscopecode1
#"







#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_0-创建临时表"   ${logfile}
Insert_Partition "${query_0}" "${logfile}" "${table}" "${source_para}"

Shlog "INFO" "query_1-创建临时表"   ${logfile}
Insert_Overwrite "${query_1}" "${table_tmp_1}" "${logfile}" "${source_para}"

Shlog "INFO" "query_2-创建临时表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_2}" "${logfile}" "${source_para}"

Shlog "INFO" "query_6-创建临时表"   ${logfile}
Insert_Overwrite "${query_6}" "${table_tmp_6}" "${logfile}" "${source_para}"

Shlog "INFO" "query_3-创建临时表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_3}" "${logfile}" "${source_para}"

Shlog "INFO" "query_4-创建临时表"   ${logfile}
Insert_Overwrite "${query_4}" "${table_tmp_4}" "${logfile}" "${source_para}"

Shlog "INFO" "query_5-创建临时表"   ${logfile}
Insert_Overwrite "${query_5}" "${table_tmp_5}" "${logfile}" "${source_para}"




Shlog "INFO" "CLAIM_CAR_REPAIR_BRAND_FITTING_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-品牌信息-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_1}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_2}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_3}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_4}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_5}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


