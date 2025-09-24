package com.fulan.dws.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHbaseDaoImpl;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.cache.DwsConfigCache;
import com.fulan.dws.dao.SummaryHBaseDaoImpl;
import com.fulan.dws.dao.impl.ISummaryDao;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstactHandler;
import com.fulan.dws.observer.chain.InitPreparepersistAfterChainHandler;
import com.fulan.dws.observer.chain.InitSummaryCalculationAfterChainHandler;
import com.fulan.dws.observer.chain.InitSummarySaveAfterChainHandler;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.where.SummaryWhere;
import com.fulan.hbase.util.PrintLogUtil_V2;
import org.apache.hadoop.hbase.CompareOperator;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SummaryAccumulationServiceImpl_V4 implements ISummaryAccumulationService{

    protected IPhysicalService physicalService;
    private InitPreparepersistAfterChainHandler preparepersistAfterChainHandler;
    private ISummaryDao summaryDao;
    protected AbstactHandler initSummaryCalculationAfterChainHandler;
    protected SummaryReadLockServiceImpl summaryReadLockServiceImpl;
    protected IPhysicalDao physicalDao;
    private InitSummarySaveAfterChainHandler initSummarySaveAfterChainHandler;

    public SummaryAccumulationServiceImpl_V4(){
        physicalService=new PhysicalServiceImpl();
        preparepersistAfterChainHandler = new InitPreparepersistAfterChainHandler();
        summaryDao = new SummaryHBaseDaoImpl();
        physicalDao = new PhysicalHbaseDaoImpl();
        initSummaryCalculationAfterChainHandler=new InitSummaryCalculationAfterChainHandler();
        summaryReadLockServiceImpl=new SummaryReadLockServiceImpl();
        initSummarySaveAfterChainHandler= new InitSummarySaveAfterChainHandler();
    }
    /**
     * 指标计算
     * @param record
     */
    @Override
    public void summaryProcess(SavePhysicalRecordVO record){
        PhysicalRecord physicalRecord=record.getReqeustRecord();
        if (physicalRecord.isStop() || physicalRecord.isExpire()) {
            return;
        }
        /**
         * 提取明细数据需要参与几个汇总数据的计算
         */
        List<TargetTableInfo> targetTableList = DwsConfigCache.getTargetRelations(physicalRecord.getTableName());
        if (targetTableList == null || targetTableList.isEmpty()) {
            return;
        }
        /**
         * 循环处理每个汇总指标
         */
        for (TargetTableInfo targetTableInfo : targetTableList) {
            try
            {
                if (targetTableInfo == null) {
                    return;
                }
                /**
                 * 提取在库的最新明细数据
                 */
                PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(physicalRecord.getTableName(),physicalRecord.getRowkey());
                if(indbPhsical==null){
                    /**
                     * 执行物理表删除，汇总表数据回退操作
                     */
                    PersistPhysicalRecord beforePhyscial=record.getSaveBeforeIndbRecord();
                    if(beforePhyscial==null){
                        continue;
                    }
                    SummaryRecord fallbackSummaryRecord=new SummaryRecord(physicalRecord,beforePhyscial,targetTableInfo);
                    if(fallbackSummaryRecord==null
                            ||fallbackSummaryRecord.isStop()){
                        /**
                         * 异常处理
                         */
                        String summaryKey="";
                        if(fallbackSummaryRecord!=null){
                            summaryKey=fallbackSummaryRecord.getRowkey();
                        }
                        String[] arr={
                                physicalRecord.getTableName(),
                                physicalRecord.getRowkey(),
                                targetTableInfo.getTargetTableName(),
                                summaryKey
                        };
                        SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1032", arr, null, "");
                        continue;
                    }
                    if(fallbackSummaryRecord.isValid()==false||StringUtil.isEmpty(fallbackSummaryRecord.getRowkey())){
                        continue;
                    }
                    /**
                     * 汇总表回退操作
                     * 操作1
                     */
                    String[] profixDwsColumn = fallbackSummaryRecord.getProfixDwsColumn();
                    if(profixDwsColumn !=null){
                        String accumulativeColName = fallbackSummaryRecord.getAccumulativeColName();
                        Arrays.stream(profixDwsColumn).forEach(profixColumn->{
                            String newAccumulativeColName = "dws_st_"+profixColumn+"_"+accumulativeColName;
                            fallbackSummaryRecord.setAccumulativeColName(newAccumulativeColName);
                            physicalNoExist_summary_fallback(fallbackSummaryRecord);
                        });
                    }else{
                        physicalNoExist_summary_fallback(fallbackSummaryRecord);
                    }
                    executeSummaryAfter(fallbackSummaryRecord);
                    continue;
                }
                /**
                 * 判断物理表数据是否满足汇总表的条件，
                 * 不满足需要考虑走回退流程，
                 * 如果满足需要走累加流程
                 */
                if(indbPhsical.getTableName().contains("CLAIM_DWD_RP_DETAIL_INFO")){
                    String proplregistScn=indbPhsical.getColumnValue("scn_tab_clmbusi_prplregist_prplregist");
                    if(StringUtil.isEmpty(proplregistScn)){
                        continue;
                    }
                }
                if(indbPhsical.getTableName().contains("CLAIM_DWD_MAX_SURVEY_USER_SIGN")){
                    String proplregistScn=indbPhsical.getColumnValue("scn_tab_clmbusi_prpduser_prpduser");
                    if(StringUtil.isEmpty(proplregistScn)){
                        continue;
                    }
                }


                SummaryRecord summaryRecord = new SummaryRecord(physicalRecord,indbPhsical, targetTableInfo);
                String[] profixDwsColumn = summaryRecord.getProfixDwsColumn();
                if(summaryRecord==null||summaryRecord.isStop()){
                    /**
                     * 异常重新处理
                     */
                    String summaryKey="";
                    if(summaryRecord!=null){
                        summaryKey=summaryRecord.getRowkey();
                    }
                    String[] arr={
                            physicalRecord.getTableName(),
                            physicalRecord.getRowkey(),
                            targetTableInfo.getTargetTableName(),
                            summaryKey
                    };
                    SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1027", arr, null, "");
                    continue;
                }
                if(summaryRecord.isValid()==false||StringUtil.isEmpty(summaryRecord.getRowkey())){
                    continue;
                }
                /**
                 * 判断物理表数据是否满足汇总表的条件，
                 */
                boolean whereResult = SummaryWhere.excute(summaryRecord, targetTableInfo);
                if(whereResult==false){
                    /**
                     * 操作2
                     */
                    if(profixDwsColumn !=null){
                        String accumulativeColName = summaryRecord.getAccumulativeColName();
                        Arrays.stream(profixDwsColumn).forEach(profixColumn->{
                            String newAccumulativeColName = "dws_st_"+profixColumn+"_"+accumulativeColName;
                            summaryRecord.setAccumulativeColName(newAccumulativeColName);
                            physicalWhereIsFalse_fallbackSummary(summaryRecord);
                        });
                    }else{
                        physicalWhereIsFalse_fallbackSummary(summaryRecord);
                    }
                    executeSummaryAfter(summaryRecord);
                    continue;
                }
                /**
                 * 如果满足汇总条件进行汇总表累加操作
                 */
                executePreparePersistAfter(summaryRecord);
                if(profixDwsColumn !=null){
                    String accumulativeColName = summaryRecord.getAccumulativeColName();
                    Arrays.stream(profixDwsColumn).forEach(profixColumn->{
                        String newAccumulativeColName = "dws_st_"+profixColumn+"_"+accumulativeColName;
                        summaryRecord.setAccumulativeColName(newAccumulativeColName);
                        physicalWhereIsTrue_summary(summaryRecord);
                    });
                }else{
                    physicalWhereIsTrue_summary(summaryRecord);
                }
                executeSummaryAfter(summaryRecord);
            }
            catch(Exception ex){
                String[] arr={
                        physicalRecord.getTableName(),
                        physicalRecord.getRowkey(),
                        targetTableInfo.getTargetTableName(),
                        targetTableInfo.getOrder().toString()
                };
                SummaryErrorUtil.setSummaryErrorCode_Continue(physicalRecord, "accumulationProcess", "SUMMARY-ERROR-1015", arr, ex, "");
                continue;
            }
        }
    }
    /**
     * 当明细表的数据不存在的时候，执行汇总表的回退操作
     * @param summaryRecord
     */
    private void physicalNoExist_summary_fallback(SummaryRecord summaryRecord){
        if(summaryRecord.getRequestPhysicalRecord().isStop()){
            return;
        }
        /**
         * 提取需要回退的值
         */
        String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();
        BigDecimal sumValue_num=this.getSummaryValueFromIndbPhysical(summaryRecord);
        if(sumValue_num==null){
            /**
             * 计算字段为空 不处理
             */
            return;
        }
        /**
         * 先累减 negative
         */
        BigDecimal sumValue_negative_num = sumValue_num.multiply(new BigDecimal(-1));
        long result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_negative_num);
        PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-1", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_negative_num+" :result="+result);
        /**
         * 在回退标记位
         */
        PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
        long signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 0l);
        PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-2", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"0"+" :signValue="+signValue);
        if(signValue==0){
            return;
        }
        else if(signValue<0){
            /**
             * 表示发生过回退
             */
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-3", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-4", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"1"+" :signValue="+fallback_signValue);

        }
        else if(signValue>0){
            /**
             * 多线程并发问题
             * 异常重投
             */
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-5", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalNoExist_summary_fallback-6", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"1"+" :signValue="+fallback_signValue);

            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    physical_summary_sign_colName,
                    String.valueOf(signValue)
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalNoExist_summary_fallback", "SUMMARY-ERROR-1039", arr, null, "");
        }
    }
    /**
     * 物理表不满足汇总表的where条件，执行汇总表的回退操作
     * 永远使用生成SummaryRecord的在库数据进行处理
     * @param summaryRecord
     *
     */
    private void physicalWhereIsTrue_summary(SummaryRecord summaryRecord){
        BigDecimal sumValue_num=this.getSummaryValueFromSummaryRecord(summaryRecord);
        if(sumValue_num==null){
            return;
        }
        /**
         * 更新汇总字段
         */
        PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
        String physical_summary_colName_colName=summaryRecord.getPhysicalSummarySign_colName();
        String physical_summary_value_colName=summaryRecord.getPhysicalSummarySign_valueName();
        String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();

        Map<String,String> map=new HashMap<String,String>();
        map.put(physical_summary_colName_colName, summaryRecord.getAccumulativeColName());
        map.put(physical_summary_value_colName,summaryRecord.getAccumulativeColValue()==null?"0":summaryRecord.getAccumulativeColValue().toString());
        boolean flag=summaryDao.checkAndUpdate(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), map,
                Constants.ETL_UPD_TM, indbPhsical.getColumnValue(Constants.ETL_UPD_TM),
                CompareOperator.GREATER_OR_EQUAL);
        PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-0", summaryRecord.getTableInfo()+":"+Constants.ETL_UPD_TM+":"+indbPhsical.getColumnValue(Constants.ETL_UPD_TM)+" :result="+flag);
        if(flag==false){
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    physical_summary_sign_colName,
                    ""
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1041", arr, null, "");
            return;
        }
        flag = summaryDao.isExsits(summaryRecord);
        if (flag == false) {
            summaryRecord.addTechnicalColumeValue(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
        }
        summaryRecord.addTechnicalColumeValue(Constants.UPD_SYS, summaryRecord.getRequestPhysicalRecord().getSystemCode());
        summaryRecord.addTechnicalColumeValue(Constants.ETL_STAT_CD,Constants.EMPTY_STR);
        summaryRecord.addTechnicalColumeValue(Constants.ETL_JOB, Constants.EMPTY_STR);
        summaryRecord.addTechnicalColumeValue(Constants.ETL_SRC, Constants.EMPTY_STR);
        summaryRecord.addTechnicalColumeValue(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
        summaryDao.saveBusinessAndTechnicalInfo(summaryRecord);
        /**
         * 汇总累加
         */
        long result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
        PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-1", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_num+" :result="+result);

        /**
         * 标记累加
         */


        long signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 1l);
        PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-2", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"1"+" :signValue="+signValue);


        if(signValue==1){
            return;
        }
        else if(signValue>1){
            BigDecimal sumValue_negative_num = sumValue_num.multiply(new BigDecimal(-1));
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_negative_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, -1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-3", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_negative_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-4", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"-1"+" :signValue="+fallback_signValue);
        }
        else if(signValue<1){
            BigDecimal sumValue_negative_num = sumValue_num.multiply(new BigDecimal(-1));
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_negative_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, -1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-5", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_negative_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsTrue_summary-6", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"-1"+" :signValue="+fallback_signValue);
            /**
             * 记录异常
             */
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    physical_summary_sign_colName,
                    String.valueOf(signValue)
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsTrue_summary", "SUMMARY-ERROR-1040", arr, null, "");
        }
    }
    /**
     * 物理表不满足汇总表的where条件，执行汇总表的回退操作
     * 永远使用生成SummaryRecord的在库数据进行处理
     * @param summaryRecord
     */
    private void physicalWhereIsFalse_fallbackSummary(SummaryRecord summaryRecord){

        if(summaryRecord.getRequestPhysicalRecord().isStop()){
            return;
        }
        /**
         * 提取需要回退的值
         */
        String physical_summary_sign_colName=summaryRecord.getPhysicalSummarySign();
        BigDecimal sumValue_num=this.getSummaryValueFromIndbPhysical(summaryRecord);
        if(sumValue_num==null){
            /**
             * 计算字段为空 不处理
             */
            return;
        }
        /**
         * 先累减 negative
         */
        BigDecimal sumValue_negative_num = sumValue_num.multiply(new BigDecimal(-1));
        long result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_negative_num);
        PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-1", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_negative_num+" :result="+result);

        /**
         * 在回退标记位
         */
        PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
        long signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, -1l);
        PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-2", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"-1"+" :signValue="+signValue);

        if(signValue==0){
            return;
        }
        else if(signValue<0){
            /**
             * 表示发生过回退
             */
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-3", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-4", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"1"+" :signValue="+fallback_signValue);
        }
        else if(signValue>0){
            /**
             * 多线程并发问题
             * 异常重投
             */
            long fallback_result=summaryDao.fallbackAccumulation(summaryRecord.getHBaseTableName(), summaryRecord.getRowkey(), summaryRecord.getAccumulativeColName(), sumValue_num);
            long fallback_signValue=summaryReadLockServiceImpl.getReadLock(indbPhsical.getHBaseTableName(), indbPhsical.getRowkey(), physical_summary_sign_colName, 1l);

            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-5", summaryRecord.getTableInfo()+":"+summaryRecord.getAccumulativeColName()+":"+sumValue_num+" :result="+fallback_result);
            PrintLogUtil_V2.println_monitor("DWS", "physicalWhereIsFalse_fallbackSummary-6", indbPhsical.getTableInfo_brief()+":"+physical_summary_sign_colName+":"+"1"+" :signValue="+fallback_signValue);
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    physical_summary_sign_colName,
                    String.valueOf(signValue)
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "physicalWhereIsFalse_fallbackSummary", "SUMMARY-ERROR-1039", arr, null, "");
        }
    }
    /**
     * 从SummaryRecord对象中提取汇总字段的值
     * @param summaryRecord
     * @return
     */
    private BigDecimal getSummaryValueFromSummaryRecord(SummaryRecord summaryRecord){
        if(summaryRecord==null){
            return null;
        }
        PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();

        BigDecimal sumValue_num=summaryRecord.getAccumulativeColValue();
        if(sumValue_num==null){
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    summaryRecord.getAccumulativeColName(),
                    ""
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "getSummaryValueFromSummaryRecord", "SUMMARY-ERROR-1028", arr, null, "");
            return null;
        }
        return sumValue_num;
    }
    /**
     * 从明细表中提取产于计算的汇总字段的值
     * @param summaryRecord
     * @return
     */
    private BigDecimal getSummaryValueFromIndbPhysical(SummaryRecord summaryRecord){
        if(summaryRecord==null){
            return null;
        }
        PersistPhysicalRecord indbPhsical=summaryRecord.getPhysicalRecordIndb();
        String summaryValueColName=summaryRecord.getPhysicalSummarySign_valueName();
        if(indbPhsical==null){
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    "",
                    "",
                    summaryValueColName,
                    ""
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "getSummaryValue", "SUMMARY-ERROR-1038", arr, null, "");
            return null;
        }
        if(StringUtil.isEmpty(summaryValueColName)){
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    summaryValueColName,
                    ""
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "getSummaryValue", "SUMMARY-ERROR-1037", arr, null, "");
            return null;
        }
        String sumValue=indbPhsical.getColumnValue(summaryValueColName);
        if(StringUtil.isEmpty(sumValue)){
            /**
             * 废弃异常处理
             * 可能明细数据一开始就是不满足条件，导致此字段不存在
             */
//			String[] arr={
//					summaryRecord.getTableName(),
//					summaryRecord.getRowkey(),
//					indbPhsical.getTableName(),
//					indbPhsical.getRowkey(),
//					summaryValueColName,
//					sumValue
//			};
//			SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "getSummaryValue", "SUMMARY-ERROR-1028", arr, null, "");
            return null;
        }
        BigDecimal sumValue_num=null;
        try{
            sumValue_num=new BigDecimal(sumValue);
        }
        catch(Exception ex){
            String[] arr={
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    indbPhsical.getTableName(),
                    indbPhsical.getRowkey(),
                    summaryValueColName,
                    sumValue
            };
            SummaryErrorUtil.setSummaryErrorCode_Stop(summaryRecord, "getSummaryValue", "SUMMARY-ERROR-1029", arr, null, "");
            return null;
        }
        return sumValue_num;
    }
    public void executePreparePersistAfter(SummaryRecord summaryRecord) {
        preparepersistAfterChainHandler.execute(summaryRecord);
    }
    public void executeSummaryAfter(SummaryRecord summaryRecord){
        initSummarySaveAfterChainHandler.execute(summaryRecord);
    }

}
