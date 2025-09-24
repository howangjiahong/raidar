package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import javax.xml.transform.Source;
import java.util.Date;
import java.util.List;
import java.util.Map;

public class 移动app签到车辆_新增max表测试 extends TestBaseWz{
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    @Test
    public void dwd_max数据校验(){
        /**
         * 删除在库历史数据
         */
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","3d15b9|川AE51C0");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","000995|949806:");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_1","c88f80|8000622595|3d15b9|川AE51C0");
        /**
         * 准备测试数据
         */
        String systemCode = "YDLPBUSI";
        String physicalTableName = "CLAIM_DWD_MAX_SURVEY_CAR_SIGN";
        String[] testDateFileName ={
            "移动app签到车辆_新增max表测试_max数据校验_mc_survey_user_sign_log.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);


        /**
         * 断言逻辑
         */
        List<SourceRecord> sourceRecords = (List<SourceRecord>) messageProcessService.getProcessResultMap().get("sourceList");
        SourceRecord sourceRecord_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO  = new SourceRecord();
        for (SourceRecord sourceRecord : sourceRecords) {
            if (sourceRecord.getTableName().equals("MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO")) {
                sourceRecord_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO = sourceRecord;
            }
        }
        String rowkey = sourceRecord_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.getRowkey();
        String tableName = sourceRecord_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.getTableName();
        String sourceSystem = sourceRecord_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.getSourceSystem();
        Map<String, String> rowMapInHbase = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + sourceSystem + Constants.SPLIC_TOPIC + tableName, rowkey);

        Assert.assertEquals("3d15b9|川AE51C0",rowkey);
        Assert.assertEquals("2020-12-15 07:55:25",rowMapInHbase.get("create_time"));
        Assert.assertEquals("0",rowMapInHbase.get("seqid"));
        Assert.assertEquals("A00",rowMapInHbase.get("priority"));


        Date createDate= DateUtil.dateUnified(rowMapInHbase.get("create_time"));
        Long time=createDate.getTime();
        String expectScn = scnGenerateService.createScn_general(time.toString(), rowMapInHbase.get("seqid"), rowMapInHbase.get("priority"))._2;
        Assert.assertEquals(expectScn,rowMapInHbase.get("scn"));

        Assert.assertEquals("1",rowMapInHbase.get("effective"));

    }


    @Test
    public void dwd_CLAIM_DWD_MAX_SURVEY_CAR_SIGN_入库测试(){
        /**
         * 删除历史数据
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_CAR_SIGN", "3d15b9|川AE51C0|36010111");
        /**
         * 准备测试数据
         */
        String systemCode = "ZHLP";
        String physicalTableName = "CLAIM_DWD_MAX_SURVEY_CAR_SIGN";
        String[] testDateFileName ={
                "移动app签到车辆_新增max表测试_max数据校验.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_CAR_SIGN", "3d15b9|川AE51C0|36010111");
        Assert.assertFalse(rowMap.isEmpty());
        Assert.assertFalse(rowMap==null);
        Assert.assertEquals("1",rowMap.get("sign_status"));
        Assert.assertEquals("2020-12-15 07:55:25",rowMap.get("sign_time"));
        Assert.assertEquals("川AE51C0",rowMap.get("licenseno"));
        Assert.assertEquals("8000622595",rowMap.get("survey_user_code"));
        Assert.assertEquals("杨彬峰",rowMap.get("survey_user_name"));
        Assert.assertEquals("36010111",rowMap.get("comcode"));



    }
}
