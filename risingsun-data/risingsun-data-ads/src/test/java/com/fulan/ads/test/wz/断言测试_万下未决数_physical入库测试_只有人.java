package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.service.impl.MessageProcessServiceImpl_v2;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * 物理表 CLAIM_DWD_NOT_END_LESS_10000_CLAIM 的断言测试类
 */
public class 断言测试_万下未决数_physical入库测试_只有人 extends TestBaseWz{

    MessageProcessServiceImpl messageProcessService;
    public 断言测试_万下未决数_physical入库测试_只有人(){
        messageProcessService = new MessageProcessServiceImpl();
    }

    static {
        System.setProperty("env","local");
    }
    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaim入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        /**
         * 准备测试数据
         */
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
            "万下未决_人_PRPLCLAIM.json"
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
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIM','5f897f|A1FA202033010000000000'
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",rowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",rowMap.get("claimno"));
        Assert.assertEquals("100",rowMap.get("sumclaim"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplregist入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLREGIST.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        Assert.assertEquals("R1FA320200000000381000",rowMap.get("registno"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prpduser入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPDUSER.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        Assert.assertEquals("6201110000",rowMap.get("usercode"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplaccidentcaserelated入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLACCIDENTCASERELATED.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","f8fa77|R1FA320200000000381000");
        Assert.assertEquals("R1FA320200000000381000",rowMap.get("registno"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplaccidentcheck入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLACCIDENTCHECK.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        Assert.assertEquals("G202008190000000000000",rowMap.get("accidentno"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_1.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("100",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("100",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("100",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_ori_lossfeetype"));


//
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));


        Assert.assertEquals("1",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的2个流水数据金额累加_累加值小于10000(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_1.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_2.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * source表 CLMBUSI_PRPLCLAIMLOSS_SIGN 断言
         */
        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("U",prplclaimlossSumRowMap.get("operationType"));
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("6100",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("6100",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("100",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_ori_lossfeetype"));

        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("6000",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_ori_lossfeetype"));

        /**
         * physical表 CLAIM_DWD_UNDECIDED_LESS1W 断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("6100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));


        Assert.assertEquals("1",physicalRowMap.get("person_type"));
        Assert.assertEquals("6100",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));

    }


    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的3个流水数据金额累加_累加值大于10000(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_1.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_2.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_3.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);


        /**
         * source表 CLMBUSI_PRPLCLAIMLOSS_SIGN 断言
         */
        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("13100",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("13100",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("100",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_3758b5|191ceaa4f73d4c569ab19b9a02f15841_ori_lossfeetype"));

        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("6000",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_64d97b|191ceaa4f73d4c569ab19b9a02f15842_ori_lossfeetype"));

        /**
         * physical表 CLAIM_DWD_UNDECIDED_LESS1W 断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("13100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));


        Assert.assertEquals("1",physicalRowMap.get("person_type"));
        Assert.assertEquals("13100",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的1个流水数据_但是该流水数据在id不变scn不变的情况下金额由小于10000变更为大于10000(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","fbb77e|191ceaa4f73d4c569ab19b9a02f15844");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","fbb77e|191ceaa4f73d4c569ab19b9a02f15844");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn不变_金额小于10000.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn不变_金额大于10000.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("17000",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("17000",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("less1wType"));

        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("17000",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
    }


    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的1个流水数据_但是该流水数据在id不变scn变小的情况下金额7000变更为500_最终physical的金额为7000(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","fbb77e|191ceaa4f73d4c569ab19b9a02f15844");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","fbb77e|191ceaa4f73d4c569ab19b9a02f15844");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn不变_金额小于10000.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn变小_金额500.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("7000",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("7000",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("7000",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的1个流水数据_但是该流水数据在id不变scn变大的情况下金额7000变更为600_最终physical的金额为600(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn不变_金额小于10000.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_id不变_scn变大_金额600.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("600",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("600",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("600",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
    }

    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的4个流水数据金额累加_前3个累加值13100大于10000_最后1个流水操作类型为D不累加(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_1.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_2.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_3.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_4_操作类型为D.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("13100",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("13100",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("less1wType"));

        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("13100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
    }



    @Test
    public void 万下未决数_physical入库测试_只有人_source数据prplclaimloss入库_1个人的4个流水数据金额累加_前3个累加值13100大于10000_最后1个流水操作类型为D且与之前第三条的流水数据的id和scn相同(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "5f897f|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "59a466|6201110000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "f8fa77|R1FA320200000000381000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","3eda8f|G202008190000000000000");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人_PRPLCLAIM.json",
                "万下未决_人_PRPLREGIST.json",
                "万下未决_人_PRPDUSER.json",
                "万下未决_人_PRPLACCIDENTCASERELATED.json",
                "万下未决_人_PRPLACCIDENTCHECK.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_1.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_2.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_3.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_4_操作类型为D.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON_人_5_操作类型为D_id与之前的流水数据id相同.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","ddcc83|R1FA320200000000381000|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("6100",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("6100",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "5f897f|A1FA202033010000000000");
        Assert.assertEquals("R1FA320200000000381000",physicalRowMap.get("registno"));
        Assert.assertEquals("A1FA202033010000000000",physicalRowMap.get("claimno"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("6100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("6201110000",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
    }


}
