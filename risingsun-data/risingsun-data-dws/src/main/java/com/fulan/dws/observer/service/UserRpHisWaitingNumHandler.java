package com.fulan.dws.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.exception.SummaryErrorUtil;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.dws.observer.chain.AbstractChainHandler;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import org.apache.hadoop.hbase.CompareOperator;
import java.util.HashMap;
import java.util.Map;

/**
 * @CLASSNAME UserRpHisWaitingNumHandler
 * @DESCRIPTION 回写当前签到人员目前有多少待查勘任务
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/12 11:11
 * @VSERSION 1.0
 **/
public class UserRpHisWaitingNumHandler extends AbstractChainHandler {

    private String USER_SIGN_TABLE_NAME = PhysicalTableNameUtil.getPhysicalHBaseTableName("CLAIM_DWD_MAX_SURVEY_USER_SIGN");

    @Override
    protected void handler(SummaryRecord summaryRecord) {
        if ("CLAIM_DWS_USER_RP_HIS_WAITING_NUM".equals(summaryRecord.getTableName())) {
            writeBackUserRpHisWaitingNum(summaryRecord);
        }
    }

    public void writeBackUserRpHisWaitingNum(SummaryRecord summaryRecord) {
        if (summaryRecord.isStop() == true || summaryRecord.isValid() == false) {
            return;
        }
        String tableName = summaryRecord.getHBaseTableName();
        String rowKey = summaryRecord.getRowkey();
        try {
            Map<String, String> resultMap = HbaseOperation.getRowMap(tableName, rowKey);
            if(resultMap.isEmpty()){
                return;
            }
            String checknum = resultMap.get("check_num");
            String scnName = "scn_check_num";
            String scnValue = Long.toString(System.currentTimeMillis());
            Map<String, String> saveMap = new HashMap<>();
            saveMap.put(scnName, scnValue);
            saveMap.put("checknum", checknum);
            saveMap.put("tobe_task_num", checknum);

            boolean isSuccess = HbaseOperation.checkAndPut(USER_SIGN_TABLE_NAME,
                    Constants.HBASE_TABLES_FAMILY,
                    rowKey,
                    saveMap,
                    scnName,
                    scnValue,
                    CompareOperator.GREATER_OR_EQUAL,
                    3,
                    null);
            if (isSuccess == false) {
                String[] arr = {
                        summaryRecord.getTableName(),
                        summaryRecord.getRowkey(),
                        summaryRecord.getTableName(),
                        summaryRecord.getRowkey(),
                        "",
                        ""
                };
                SummaryErrorUtil.setSummaryErrorCode_Continue(summaryRecord.getRequestPhysicalRecord(),
                        "",
                        "SUMMARY-ERROR-1044",
                        arr,
                        null,
                        "");
            }
        } catch (Exception e) {
            String[] arr = {
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    summaryRecord.getTableName(),
                    summaryRecord.getRowkey(),
                    "",
                    ""
            };
            SummaryErrorUtil.setSummaryErrorCode_Continue(summaryRecord.getRequestPhysicalRecord(),
                    "",
                    "SUMMARY-ERROR-1044",
                    arr,
                    e,
                    "");
        } finally {
            DataSync2KafkaImpl.topicDistribute(USER_SIGN_TABLE_NAME,rowKey);
        }
    }
}
