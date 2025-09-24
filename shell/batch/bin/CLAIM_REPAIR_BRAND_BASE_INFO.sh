#!/bin/bash
###############################################################################
#脚本名称:      CLAIM_REPAIR_BRAND_BASE_INFO.sh 
#脚本功能:      宽表-维修厂-宽表生成逻辑
#编写人  :      panwei
#编写日期:      2021-09-28  
#修改记录:      
# sh CLAIM_REPAIR_BRAND_BASE_INFO.sh -s 2021-04-27 -e 2021-04-28 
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
sevendaysago=`date -d "$v_end_date -7 day" +%Y%m%d`

part_zone=${v_end_date//-/}
currenttime=${v_end_date}

owner_1=${CH_ZZT_ZHLP} #主题层库
owner_2=${CH_ZYY_ZHLP} #应用层落地库


#############################
# 设计存储临时表("="附近不要留空格)
#############################
table="${owner_1}.CLAIM_REPAIR_BRAND_BASE_INFO"            # 修理厂基础数据表
table_tmp_1="${owner_1}.CLAIM_REPAIR_BRAND_ACCESSORY_INDEX"   # 配件指数表
table_tmp_2="${owner_1}.CLAIM_REPAIR_BRAND_LOSS_INFO"   # 修理厂定损表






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

# 修理厂基础数据表
query_1="
select t.factorycode                                                                   AS Garg_No                --修理厂代码
     , t.factoryname                                                                   AS Garg_Nm                --修理厂名称
     , t.organization                                                                  AS Organization           --组织机构代码
     , CASE WHEN t.IS4S = '1' THEN '4S' ELSE '综修' END                                AS Is4S                --修理厂类型,
     , t.iscooperation                                                                 AS Iscooperation          --是否合作
     , CASE 
          WHEN t.cooperateType='0' THEN '车商'
          WHEN t.cooperateType='1' THEN '电商'
          WHEN t.cooperateType='2' THEN '金融'
          WHEN t.cooperateType='3' THEN '重客'
          WHEN t.cooperateType='4' THEN '综合'
          WHEN t.cooperateType='5' THEN '理赔'
          WHEN t.cooperateType='6' THEN '其他'
          WHEN t.cooperateType='7' THEN '直销/个贷'
          WHEN t.cooperateType='8' THEN '直团'
          WHEN t.cooperateType='9' THEN '保贷'
          WHEN t.cooperateType='10' THEN '互动'
          WHEN t.cooperateType='11' THEN '银保'
          WHEN t.cooperateType='12' THEN '专兼代'
          ELSE '无'  END                                                               AS Cooperate_Type         --合作类型
     , t.address                                                                       AS Garg_Address           --修理厂地址
     , t.platfactorycode                                                               AS Platfactory_Cd         --北京平台修理厂代码
     , t.platfactorycodesh                                                             AS Platfactory_Cd_SH      --上海平台修理厂代码
     , t.channelenddate                                                                AS Channel_End_Dttm       --规则有效期
     , t.ruleValidStatus                                                               AS RuleValidStatus        --规则是否有效
     , t.validstatus                                                                   AS Validstatus            --修理厂状态
     , t.comcode                                                                       AS ComCode                --归属机构代码
     , tt.comcname                                                                     AS ComcName               --归属机构
     , t.blacklistflag                                                                 AS BlackListFlag          --黑名单
     , t.inforemark                                                                    AS InfoRemark             --备注
     , a.repsumrepairinmonth                                                           AS RepSumRepairInMonth    --当月已推修金额
     , a.repsumrepairinyear                                                            AS RepSumRepairInYear     --当年已推修金额
     , a.firstrepairtimeinyear                                                         AS FirstRepairTimeInYear  --当年首次推修时间
     , bb.discount                                                                     as Discount1              --厂方价平均折率
     , cc.discount                                                                     as Discount2              --原厂件平均折率
     , dd.discount                                                                     as Discount3              --品牌件平均折率
     , ee.discount                                                                     as Discount4              --工时系数平均折率
     , gg.straightmanagerate                                                           AS Straight_Manage_Rate   --直供管理费平均值
     , gg.nostraightmanagerate                                                         AS Nostraight_Manage_Rate --非直供管理费平均值
     , hh.discount                                                                     as Discount5              --多面加扣系数平均值
     , t.gradenew                                                                      AS Grade_new              --新等级
     , t.gradeold                                                                      AS Grade_old              --旧等级
     , tx.paidrate                                                                     AS Paid_Rate              --历年赔付率
     , tx.premium                                                                      AS Premium                --本年保费
     , tx.simplecost                                                                   AS SimpleCost             --简单边际成本
     , tx.sumlossapproval                                                              AS Sumlossapproval        --本年核损通过金额
     , tx.sumlossapprovalyear                                                          AS SumlossapprovalYear    --年化核损通过金额
     , tx.weibaorate                                                                   AS WeiBao_Rate            --维保比
     , tx.yearpremium                                                                  AS YearPremium            --年化保费
     , t.protecttimeflag                                                               AS ProtectTimeFlag        --是否保护期
     , t.startprotecttime                                                              AS Start_Protect_Dttm     --保护期开始时间
     , t.endprotecttime                                                                AS End_Protect_Dttm       --保护期结束时间
from ch_zjc.clmbusi_prpdfactory t
         left join ch_zjc.clmbusi_prplfactoryrepairinfo a
                   on t.factorycode = a.factorycode
         left join (select b.factorycode,
                           cast(avg(b.discount) as decimal(10, 2)) as discount
                    from ch_zjc.clmbusi_prplcomponentrule b
                    where b.pricetype = '1' 
                    group by b.factorycode
                    ) bb
                   on t.factorycode = bb.factorycode
         left join (select c.factorycode,
                           cast(avg(c.discount) as decimal(10, 2)) as discount
                    from ch_zjc.clmbusi_prplcomponentrule c
                    where c.pricetype = '3'
                    group by c.factorycode
                    ) cc
                   on t.factorycode = cc.factorycode
         left join (select d.factorycode,
                           cast(avg(d.discount) as decimal(10, 2)) as discount
                    from ch_zjc.clmbusi_prplcomponentrule d
                    where d.pricetype = '2'
                    group by d.factorycode
                    ) dd
                   on t.factorycode = dd.factorycode
         left join (select ef.factorycode,
                           cast(avg(ef.discount) as decimal(10, 2)) as discount
                    from (select e.factorycode, e.discount
                          from ch_zjc.clmbusi_prplseriesfeerule e
                          union all
                          select f.factorycode, f.discount
                          from ch_zjc.clmbusi_prplseriesgroupfeerule f
                         ) ef
                    group by ef.factorycode
                    ) ee
                   on t.factorycode = ee.factorycode
         left join (select g.factorycode,
                           cast(avg(g.straightmanagerate) as decimal(10, 2))   as straightmanagerate,
                           cast(avg(g.nostraightmanagerate) as decimal(10, 2)) as nostraightmanagerate
                    from ch_zjc.clmbusi_prplmanagefeerate g
                    group by g.factorycode
                    ) gg
                   on t.factorycode = gg.factorycode
         left join (select h.factorycode,
                           cast(avg(h.discount) as decimal(10, 2)) as discount
                    from ch_zjc.clmbusi_prplfreerule h
                    group by h.factorycode
                    ) hh
                   on t.factorycode = hh.factorycode
         left join ch_zjc.clmbusi_prpdcompany tt
                   on tt.comcode = t.comcode
         left join ch_zjc.clmbusi_prplfactorykeytarget tx
                   on t.factorycode = tx.factorycode
where t.factorytype = '10'
  and t.businessType != 'D'
"

# 配件指数表
query_2="
select case when c.peacecaseflag = 'N' then c.modelcategoryname else c.VEHKINDNAME end as car_type                -- 车辆种类
     , a.PARTSTANDARD                                                                  as PartStandard            -- 配件名称,
     , a.PARTSTANDARDCODE                                                              as Part_Cd                 -- 配件代码,
     , a.ORIGINALCODE                                                                  as Original_Cd             -- 配件代码1,
     , a.THIRDFACTORYFLAG                                                              as Thirdfactory_Ind        -- 是否外修,
     , a.CHGCOMPSET                                                                    as Chg_Part_Price_Plan     -- 换件价格方案,
     , c.verifyenddate                                                                 as Verify_End_Dttm         -- 核损通过日期,
     , d.REPAIRCODE                                                                    as Garg_No                 -- 修理厂代码,
     , d.REPAIRNAME                                                                    as Garg_Nm                 -- 修理厂名称,
     , b.registno                                                                      as Regist_No               -- 报案号,
     , e.comcode                                                                       as comcode                 -- 定损机构,
     , b.itemno                                                                        as Veh_No                  -- 车辆序号,
     , V.VinNo                                                                         as Vin_No                  -- 车架号,
     , V.ActualLicenseNo                                                               as License_No              -- 车牌号,
     , c.VEHBRANDCODE                                                                  as Vehbrand_Cd             -- 品牌代码,
     , c.VEHBRANDNAME                                                                  as Vehbrand_Nm             -- 品牌名称,
     , c.VEHGROUPCODE                                                                  as Vehgroup_Cd             -- 车组代码,
     , c.VEHGROUPNAME                                                                  as Vehgroup_Nm             -- 车组名称,
     , c.Vehcertainname                                                                as Vehcertain_Nm           -- 车型名称,
     , c.lossapprovalcode                                                              as Lossapprovalcode        -- 定损员代码,
     , c.VERIFYCODE                                                                    as Verify_Cd               -- 核损员代码,
     , c.VERIFYNAME                                                                    as Verify_Nm               -- 核损员姓名,
     , CASE WHEN d.is4s = '1' THEN '4S' ELSE '综修' END                                as Is4S                    -- 修理厂类型,
     , c.LOSSAPPROVALID                                                                as LossapprovalId          -- 定损单ID,
     , a.SELFCONFIGFLAG                                                                as Selfconfig_Flag         -- 点选类型,
     , e.username                                                                      as username                -- 定损员名称,
     , a.QUANTITY                                                                      as Chg_Part_Quantity       -- 换件数量,
     , a.PURCHASESPRICE                                                                as Purchases_Amt           -- 进货价,
     , a.REFPRICE1                                                                     as Ref_Amt1                -- 系统厂方价,
     , a.refprice2                                                                     as Ref_Amt2                -- 系统市场价,
     , a.LOCPRICE4                                                                     as Loc_Amt4                -- 适用价,
     , a.LOCPRICE2                                                                     as Loc_Amt2                -- 原厂价,
     , a.LOCPRICE3                                                                     as Loc_Amt3                -- 品牌价,
     , a.OFFERFLAG                                                                     as Quote_Ind               -- 是否报价,
     , a.OFFERPRICE                                                                    as Offer_Amt               -- 报价金额,
     , a.upperlimitprice                                                               as Safe_4s_Amt             -- 平安4s价格,
     , a.reFunitPrice                                                                  as Safe_Ref_Amt            -- 平安参考价,
     , c.peacecaseflag                                                                 as Peace_Case_Flag         -- 定损工具类型,
     , a.SELFRATE                                                                      as Self_Rate               -- 自付,
     , a.unitprice                                                                     as Loss_Aprv_Unit_Amt      -- 定损单价,
     , a.SUMDEFLOSS                                                                    as Sum_Loss_Apprv_Unit_Amt -- 总定损单价,
     , a.STRAIGHTRATE                                                                  as Straight_Rate           -- 直供管理费率,
     , a.MANAGEFEERATE                                                                 as Managefee_Rate          -- 管理费率,
     , a.SYSTEMCOMPCODE                                                                as System_Comp_cd          -- 配件唯一编号,
     , case
           when a.DIRECTBUYFLAG = '1' then '是'
           when a.DIRECTBUYFLAG = '0' then '否'
       end                                                                             as Direct_Buy_Flag         -- 是否配件直供,
     , F.INSUREDCODE                                                                   as Insured_Cd              -- 被保险人代码,
     , F.INSUREDNAME                                                                   as Insured_Nm              -- 被保险人姓名,
     , F.REPORTORNAME                                                                  as Reportor_Nm             -- 报案人姓名,
     , F.REPORTORPHONENO                                                               as Reportor_Phone          -- 报案人电话,
     , F.REPORTORMOBILE                                                                as Reportor_Mobile         -- 报案人手机,
     , F.INDEMNITYDUTYRATE                                                             as Indemnity_Duty_Rate     -- 责任比例,
     , V.ENROLLDATE                                                                    as Enroll_Dttm             -- 初登日期,
     , a.inserttimeforhis                                                              as His_Insert_Dttm
from ch_zjc.clmbusi_PRPLCARCOMPONENT a,
     ch_zjc.clmbusi_prplclaimlossitems b,
     ch_zjc.clmbusi_PRPLCARLOSSAPPROVAL c,
     ch_zjc.clmbusi_prpduser e,
     ch_zjc.clmbusi_PrpLCar V,
     ch_zjc.clmbusi_PRPLREGIST F,
     ch_zjc.clmbusi_PRPLREPAIRCHANNEL d
where a.LOSSAPPROVALID = c.LOSSAPPROVALID
  and b.itemid = c.itemid
  and e.usercode = c.lossapprovalcode
  and b.registno = F.REGISTNO
  and d.itemid = c.itemid
  AND V.ITEMID = a.ITEMID
  and d.itemid = v.itemid 
  and nvl(d.REPAIRCODE,'')<>''                                              
"
# 修理厂定损表

query_3="
SELECT    C.REPAIRCODE                                                                                             as Garg_No            --修理厂代码,
          ,C.REPAIRNAME                                                                                            as Garg_Nm            --修理厂名称,
          ,C.COOPERATETYPE                                                                                         as Cooperate_Type     --合作类型,
          , CASE
               WHEN C.COOPERATETYPE = '车商' THEN '车商'
               WHEN C.COOPERATETYPE = '理赔' THEN '理赔'
               ELSE '其他'
          END                                                                                                      as Channel_type       --渠道类型
          , CASE 
               when nvl(F.COMCODE,'') = '' THEN substr(A.LOSSAPPROVALCOMCODE, 1, 8) 
               ELSE substr(F.COMCODE, 1, 8)
          END                                                                                                      as comcode            --修理厂归属机构,
          , CASE 
               WHEN C.IS4S = '1' THEN '4S' ELSE '综修' 
          END                                                                                                      as Is4S                --修理厂类型,
          , CASE
               WHEN A.VERIPFINALDATE IS NULL OR A.VERIFYFINALDATE >= A.VERIPFINALDATE THEN to_date(A.VERIFYFINALDATE)
               ELSE to_date(A.VERIPFINALDATE) 
          END                                                                                                      as Verip_Final_Dttm   --双核通过月
          , COUNT(DISTINCT (A.ITEMID))                                                                             as ItemId_Num         --定损单数量,
          , SUM(A.SUMFEE)                                                                                          as Sum_Fee_Amt        --定损总金额,
          , SUM(A.SUMFEE) / 10000                                                                                  as Sum_Fee_Amt_W      --定损总金额万元,
          , SUM(T.CP)                                                                                              as CP                 --换件项目数,
          , SUM(T.SU)                                                                                              as SU                 --单价合计,
          , SUM(T.SQ)                                                                                              as SQ                 --定损换件数,
          , SUM(A.SUMCHGCOMPFEE)                                                                                   as Sum_Chgcomp_Fee    --定损换件合计,
          , SUM(A.SUMCHGCOMPFEE) / 10000                                                                           as Sum_Chgcomp_Fee_W  --定损换件合计万元,
          , SUM(T.FZ)                                                                                              as FZ                 --价格指数定损合计,
          , SUM(T.FM)                                                                                              as FM                 --价格指数4S参考价合计,
          , SUM(A.SUMOTHERFEE)                                                                                     as Sum_Other_Fee      --外修合计,
          , SUM(A.SUMOTHERFEE) / 10000                                                                             as Sum_Other_Fee_W    --外修合计万元,
          , SUM(A.SUMMANHOURFEE)                                                                                   as Sum_Man_Hour_Fee   --工时合计,
          , SUM(A.SUMMANHOURFEE) / 10000                                                                           as Sum_Man_Hour_Fee_W --工时合计万元,
          , SUM(G.zldshj)                                                                                          as Discount_Loss_Amt  --工时折率定损价,
          , SUM(G.zlckhj)                                                                                          as Discount_Refer_Amt --工时折率参考价,
          , SUM(G.zlyshj)                                                                                          as Discount_Ori_Amt   --工时折率原始价
FROM ch_zjc.clmbusi_PRPLCARLOSSAPPROVAL A
INNER JOIN ch_zjc.clmbusi_PRPLREPAIRCHANNEL C
   ON C.ITEMID = A.ITEMID
INNER JOIN ch_zjc.clmbusi_PRPDUSER U
   ON U.USERCODE = A.LOSSAPPROVALCODE
 LEFT JOIN ch_zjc.clmbusi_PRPDFACTORY F
   ON F.FACTORYCODE = C.REPAIRCODE
 LEFT JOIN(SELECT A.LOSSAPPROVALID,
               A.VEHBRANDNAME,
               COUNT(B.PARTSTANDARD)  CP,
               SUM(B.UNITPRICE)       SU,
               SUM(B.QUANTITY)        SQ,
               SUM(B.SUMDEFLOSS)      SS,
               SUM(CASE
                         WHEN (CASE WHEN A.PEACECASEFLAG = 'N' AND B.REFPRICE1 IS NULL THEN B.upperlimitprice else B.REFPRICE1 end) /(1/B.SUMDEFLOSS) <> 0  AND (CASE WHEN A.PEACECASEFLAG = 'N' AND B.REFPRICE1 IS NULL THEN B.upperlimitprice else B.REFPRICE1 end) IS NOT NULL
                         THEN B.SUMDEFLOSS
                         ELSE NULL 
                         END)         FZ,
               SUM(CASE
                         WHEN (CASE WHEN A.PEACECASEFLAG = 'N' AND B.REFPRICE1 IS NULL THEN B.upperlimitprice else B.REFPRICE1 end) /(1/B.SUMDEFLOSS)  <> 0 AND (CASE  WHEN A.PEACECASEFLAG = 'N' AND B.REFPRICE1 IS NULL THEN B.upperlimitprice else B.REFPRICE1 end) IS NOT NULL 
                         THEN (CASE WHEN A.PEACECASEFLAG = 'N' AND B.REFPRICE1 IS NULL THEN B.upperlimitprice else B.REFPRICE1 end) /(1/B.QUANTITY)
                         ELSE NULL 
                         END)         FM
           FROM ch_zjc.clmbusi_PRPLCARLOSSAPPROVAL A
          inner join ch_zjc.clmbusi_PRPLCARCOMPONENT B
             on A.LOSSAPPROVALID = B.LOSSAPPROVALID
          WHERE B.THIRDFACTORYFLAG <> '1'
            AND A.VERIFYFLAG in ('1', '3')
            AND A.VERIPFLAG in ('1', '3', 'N')
          GROUP BY A.VEHBRANDNAME, A.LOSSAPPROVALID) T
             ON T.LOSSAPPROVALID = A.LOSSAPPROVALID
 LEFT JOIN(SELECT A.LOSSAPPROVALID,
               SUM(CASE
                         WHEN B.MANPOWERDISCOUNTPRICE IS NOT NULL AND B.MANPOWERDISCOUNTPRICE /(1/B.SUMCETAINLOSS) <> 0
                              THEN B.SUMCETAINLOSS
                         ELSE NULL END) as zldshj, --折率定损合计,
               SUM(CASE
                         WHEN B.MANPOWERDISCOUNTPRICE IS NOT NULL AND B.MANPOWERDISCOUNTPRICE /(1/B.SUMCETAINLOSS) <> 0
                              THEN B.MANPOWERDISCOUNTPRICE
                         ELSE NULL END) as zlckhj,--折率参考合计,
               SUM(CASE
                         WHEN B.MANPOWERDISCOUNTPRICE IS NOT NULL
                          AND B.MANPOWERDISCOUNTPRICE/(1/B.SUMCETAINLOSS) <> 0 
                          AND B.MANPOWERDISCOUNT IS NOT NULL 
                          and B.MANPOWERDISCOUNT <> 0 
                          AND B.MULTIASPECTRULEDISCOUNT IS NOT NULL 
                          AND B.MULTIASPECTRULEDISCOUNT <> 0
                         THEN B.MANPOWERDISCOUNTPRICE / (B.MANPOWERDISCOUNT / 100) / (B.MULTIASPECTRULEDISCOUNT / 100)

                         WHEN B.MANPOWERDISCOUNTPRICE IS NOT NULL 
                          AND B.MANPOWERDISCOUNTPRICE /(1/B.SUMCETAINLOSS)<> 0 
                          AND B.MANPOWERDISCOUNT IS NOT NULL 
                          and B.MANPOWERDISCOUNT <> 0 
                          AND (B.MULTIASPECTRULEDISCOUNT IS NULL OR B.MULTIASPECTRULEDISCOUNT = 0)
                         THEN B.MANPOWERDISCOUNTPRICE / (B.MANPOWERDISCOUNT / 100)
                         
                         WHEN B.MANPOWERDISCOUNTPRICE IS NOT NULL 
                          AND B.MANPOWERDISCOUNTPRICE/(1/B.SUMCETAINLOSS) <> 0 
                          AND (B.MANPOWERDISCOUNT IS NULL OR B.MANPOWERDISCOUNT = 0) 
                          AND B.MULTIASPECTRULEDISCOUNT IS NOT NULL
                          AND B.MULTIASPECTRULEDISCOUNT <> 0
                         THEN B.MANPOWERDISCOUNTPRICE / (B.MULTIASPECTRULEDISCOUNT / 100)
                    ELSE NULL  
                    END)               as zlyshj--折率原始合计
           FROM ch_zjc.clmbusi_PRPLCARLOSSAPPROVAL A
          inner join ch_zjc.clmbusi_PRPLCARREPAIRFEE B
             on A.LOSSAPPROVALID = B.LOSSAPPROVALID
          WHERE A.VERIFYFLAG in ('1', '3')
            AND A.VERIPFLAG in ('1', '3', 'N')
          GROUP BY A.LOSSAPPROVALID
          ) G
          ON G.LOSSAPPROVALID = A.LOSSAPPROVALID
WHERE A.VERIFYFLAG in ('1', '3')
  AND A.VERIPFLAG in ('1', '3', 'N')
  AND nvl(C.REPAIRCODE,'')<>'' AND C.REPAIRCODE<>'0'
GROUP BY
      C.REPAIRCODE
     ,C.REPAIRNAME
     ,C.COOPERATETYPE
     , case when C.COOPERATETYPE = '车商' then '车商' when C.COOPERATETYPE = '理赔' then '理赔' else '其他' end
     , CASE when nvl(F.COMCODE,'') = '' THEN substr(A.LOSSAPPROVALCOMCODE, 1, 8) ELSE substr(F.COMCODE, 1, 8) END
     , CASE WHEN C.IS4S = '1' THEN '4S' ELSE '综修' END
     , CASE WHEN A.VERIPFINALDATE IS NULL OR A.VERIFYFINALDATE >= A.VERIPFINALDATE THEN to_date(A.VERIFYFINALDATE) ELSE to_date(A.VERIPFINALDATE) END  
"


#####################################程序运行###################################
#开始打印日志
begintime=`date +"%s"`
Begin_Info "${sh_name}" "${run_info}" ${logfile}

#装配QUERY到SP函数

Shlog "INFO" "query_1-修理厂基础数据表"   ${logfile}
Insert_Overwrite "${query_1}" "${table}" "${logfile}"  "${source_para}" # 维修厂基本信息表

Shlog "INFO" "query_2-修理厂配件指数表"   ${logfile}
Insert_Overwrite "${query_2}" "${table_tmp_1}" "${logfile}" "${source_para}" # 配件指数表

Shlog "INFO" "query_3-修理厂定损表"   ${logfile}
Insert_Overwrite "${query_3}" "${table_tmp_2}" "${logfile}" "${source_para}" # 修理厂定损表



Shlog "INFO" "CLAIM_REPAIR_BRAND_BASE_INFO.sh"   ${logfile}
Shlog "INFO" "宽表-维修厂-宽表生成逻辑"   ${logfile}


Refresh_Table "${owner_1}" "${table}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_1}" "${logfile}"
Refresh_Table "${owner_1}" "${table_tmp_2}" "${logfile}"

endtime=`date +"%s"`
runtime=$(($endtime-$begintime))
Shlog "INFO" "总运行时间${runtime}秒"  ${logfile}
#结束
End_Info ${logfile}
################################################################################


