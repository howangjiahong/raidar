package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * 物理表 CLAIM_DWD_NOT_END_LESS_10000_CLAIM 的断言测试类
 */
public class 断言测试_万下未决数_physical入库测试_人财车均存在 extends TestBaseWz{

    MessageProcessServiceImpl messageProcessService;
    public 断言测试_万下未决数_physical入库测试_人财车均存在(){
        messageProcessService = new MessageProcessServiceImpl();
    }

    static {
        System.setProperty("env","local");
    }
    @Test
    public void source数据prplclaim入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        /**
         * 准备测试数据
         */
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
            "万下未决_人车财_PRPLCLAIM.json"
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
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("4",rowMap.get("sumclaim"));
        Assert.assertEquals("A000146313223919970000563170",rowMap.get("scn"));
    }

    @Test
    public void source数据prplregist入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLREGIST.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("A000146313194557360000005628",rowMap.get("scn"));
    }

    @Test
    public void source数据prpduser入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPDUSER.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        Assert.assertEquals("6201110001",rowMap.get("usercode"));
    }

    @Test
    public void source数据prplaccidentcaserelated入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED","9982d1|R1FA320200000000381001");
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
    }

    @Test
    public void source数据prplaccidentcheck入库(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLACCIDENTCHECK.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        Assert.assertEquals("G202008190000000000001",rowMap.get("accidentno"));
    }

    @Test
    public void 财入库_physical被标识为财且金额为100(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变小_id变小_金额由100变为200的财_physical被标识为财且金额为300(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变小_金额由100变为200_id变小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("300",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("300",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("98ca3d|171ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 财的流水数据断言 scn小的 id小的  金额200
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("200",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000000",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("300",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("300",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变小_id变小_金额由100变为20000的财_physical被标识为财且金额为20100_physical操作类型为D(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变小_金额由100变为20000_id变小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("20100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("20100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("98ca3d|171ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 财的流水数据断言 scn小的 id小的  金额200
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("20000",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000000",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("20100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("20100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id不变_金额由100变为200的财_physical被标识为财且金额为200(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_id不变_金额由100变为200.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("200",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("200",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("200",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("200",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("200",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id不变_操作类型变为D_金额由100变为200的财_physical被标识为0且金额为0_physical操作类型为D(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_id不变_操作类型变为D_金额由100变为200.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("0",rowMap.get("claim_money"));
        Assert.assertEquals("0",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("200",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("0",physicalRowMap.get("claim_money"));
        Assert.assertEquals("0",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id不变_金额由100变为20000的财_physical被标识为财且金额为20000_physical操作类型为D(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_id不变_金额由100变为20000.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("20000",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("20000",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("20000",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("20000",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("20000",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id不变_操作类型变为D_金额由100变为20000的财_physical被标识为0且金额为0_physical操作类型为D(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_id不变_操作类型变为D_金额由100变为20000.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("0",rowMap.get("claim_money"));
        Assert.assertEquals("0",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("20000",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("0",physicalRowMap.get("claim_money"));
        Assert.assertEquals("0",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id变小_金额由100变为200的财_physical被标识为财且金额为300(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_金额由100变为200_id变小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("300",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("300",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("98ca3d|171ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 财的流水数据断言 scn大的 id小的  金额200
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("200",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("300",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("300",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变大_id变小_金额由100变为20000的财_physical被标识为财且金额为20100(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变大_金额由100变为20000_id变小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("20100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("20100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("98ca3d|171ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 财的流水数据断言 scn大的 id小的  金额20000
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("20000",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000020000000001",rowMap.get("sign_prplclaimloss_98ca3d|171ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("20100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("20100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财入库_再次发送scn变小_id不变_金额由100变为200的财_physical被标识为财且金额为100(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_scn变小_金额由100变为200_id不变.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财和车依次入库_physical被标识为车且金额为300(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("300",rowMap.get("car_money"));
        Assert.assertEquals("1",rowMap.get("car_type"));
        Assert.assertEquals("300",rowMap.get("claim_money"));
        Assert.assertEquals("3",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("a94e23|191ceaa4f73d4c569ab19b9a02f15851",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("300",physicalRowMap.get("car_money"));
        Assert.assertEquals("1",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("300",physicalRowMap.get("claim_money"));
        Assert.assertEquals("3",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财和车依次入库_不改变scn和id再发送D的车_physical被标识为财且金额为100(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_D.json"

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("a94e23|191ceaa4f73d4c569ab19b9a02f15851",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财和车依次入库_不改变scn和id再依次发送车和财的D_physical被标识为0且金额为0(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_D.json"

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        /**
         * PRPLCLAIM_SIGN的数据断言
         */
        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("0",rowMap.get("claim_money"));
        Assert.assertEquals("0",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));

        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("0",physicalRowMap.get("claim_money"));
        Assert.assertEquals("0",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));
    }

    @Test
    public void 财和车和人依次入库_physical被标识为人且金额为500(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("300",rowMap.get("car_money"));
        Assert.assertEquals("1",rowMap.get("car_type"));
        Assert.assertEquals("500",rowMap.get("claim_money"));
        Assert.assertEquals("1",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("500",rowMap.get("person_money"));
        Assert.assertEquals("1",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("8898ac|191ceaa4f73d4c569ab19b9a02f15852",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("300",physicalRowMap.get("car_money"));
        Assert.assertEquals("1",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("500",physicalRowMap.get("claim_money"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("500",physicalRowMap.get("person_money"));
        Assert.assertEquals("1",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再次发送D的人_physical被标识为车且金额为300(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON_D.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("300",rowMap.get("car_money"));
        Assert.assertEquals("1",rowMap.get("car_type"));
        Assert.assertEquals("300",rowMap.get("claim_money"));
        Assert.assertEquals("3",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("8898ac|191ceaa4f73d4c569ab19b9a02f15852",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("300",physicalRowMap.get("car_money"));
        Assert.assertEquals("1",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("300",physicalRowMap.get("claim_money"));
        Assert.assertEquals("3",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再次发送D的人_才发送id和scn不变金额变为20000的车_physical被标识为车且金额为20000且physical操作类型为D(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_金额20000.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("20000",rowMap.get("car_money"));
        Assert.assertEquals("1",rowMap.get("car_type"));
        Assert.assertEquals("20000",rowMap.get("claim_money"));
        Assert.assertEquals("3",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("a94e23|191ceaa4f73d4c569ab19b9a02f15851",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("20000",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("20000",physicalRowMap.get("car_money"));
        Assert.assertEquals("1",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("20000",physicalRowMap.get("claim_money"));
        Assert.assertEquals("3",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再依次发送D的人和D的车_physical被标识为财且金额为100(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_D.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("100",rowMap.get("claim_money"));
        Assert.assertEquals("2",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("100",rowMap.get("property_money"));
        Assert.assertEquals("1",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("a94e23|191ceaa4f73d4c569ab19b9a02f15851",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("100",physicalRowMap.get("claim_money"));
        Assert.assertEquals("2",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("100",physicalRowMap.get("property_money"));
        Assert.assertEquals("1",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再依次发送D的人和D的财_physical被标识为车且金额为300(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_D.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("300",rowMap.get("car_money"));
        Assert.assertEquals("1",rowMap.get("car_type"));
        Assert.assertEquals("300",rowMap.get("claim_money"));
        Assert.assertEquals("3",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("300",physicalRowMap.get("car_money"));
        Assert.assertEquals("1",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("300",physicalRowMap.get("claim_money"));
        Assert.assertEquals("3",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再依次发送D的车和D的财_physical被标识为人且金额为500(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_D.json",

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("500",rowMap.get("claim_money"));
        Assert.assertEquals("1",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("1",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("500",rowMap.get("person_money"));
        Assert.assertEquals("1",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("I",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("500",physicalRowMap.get("claim_money"));
        Assert.assertEquals("1",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("1",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("U",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("500",physicalRowMap.get("person_money"));
        Assert.assertEquals("1",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

    @Test
    public void 财和车和人依次入库_不改变scn和id再依次发送D的人和D的车和D的财_physical被标识为0且金额为0(){
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM", "ada22b|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER", "581b22|6201110001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCASERELATED", "9982d1|R1FA320200000000381001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLACCIDENTCHECK","e5b438|G202008190000000000001");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","64a0c9|191ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","98ca3d|171ceaa4f73d4c569ab19b9a02f15853");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","a94e23|191ceaa4f73d4c569ab19b9a02f15851");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIMLOSS_INDEX_M","8898ac|191ceaa4f73d4c569ab19b9a02f15852");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");
        String systemCode = "CLMBUSI";
        String[] testDateFileName ={
                "万下未决_人车财_PRPLCLAIM.json",
                "万下未决_人车财_PRPLREGIST.json",
                "万下未决_人车财_PRPDUSER.json",
                "万下未决_人车财_PRPLACCIDENTCASERELATED.json",
                "万下未决_人车财_PRPLACCIDENTCHECK.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PERSON_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_CAR_D.json",
                "万下未决_人车财_PRPLCLAIMLOSS_PROPERTY_D.json"

        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         * 执行入库逻辑
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> rowMap = HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","598cbf|R1FA320200000000381001|ADFA202033010000000001");
        Assert.assertEquals("0",rowMap.get("car_money"));
        Assert.assertEquals("0",rowMap.get("car_type"));
        Assert.assertEquals("0",rowMap.get("claim_money"));
        Assert.assertEquals("0",rowMap.get("claim_type"));
        Assert.assertEquals("ADFA202033010000000001",rowMap.get("claimno"));
        Assert.assertEquals("0",rowMap.get("less1wType"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        Assert.assertEquals("0",rowMap.get("person_money"));
        Assert.assertEquals("0",rowMap.get("person_type"));
        Assert.assertEquals("0",rowMap.get("property_money"));
        Assert.assertEquals("0",rowMap.get("property_type"));
        Assert.assertEquals("R1FA320200000000381001",rowMap.get("registno"));
        Assert.assertEquals("64a0c9|191ceaa4f73d4c569ab19b9a02f15853",rowMap.get("request_source_key"));
        Assert.assertEquals("CLMBUSI",rowMap.get("src_sys"));
        Assert.assertEquals("PRPLCLAIMLOSS_SIGN",rowMap.get("tableName"));
        /**
         * 财的流水数据断言
         */
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_ori_lossfeetype"));
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_lossfeetype"));
        Assert.assertEquals("100",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_64a0c9|191ceaa4f73d4c569ab19b9a02f15853_scn"));
        /**
         * 车的流水数据断言
         */
        Assert.assertEquals("0",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_ori_lossfeetype"));
        Assert.assertEquals("3",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_lossfeetype"));
        Assert.assertEquals("300",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_a94e23|191ceaa4f73d4c569ab19b9a02f15851_scn"));
        /**
         * 人的流水数据断言
         */
        Assert.assertEquals("2",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_ori_lossfeetype"));
        Assert.assertEquals("1",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_lossfeetype"));
        Assert.assertEquals("500",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_money"));
        Assert.assertEquals("D",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_operation_type"));
        Assert.assertEquals("A000000000000000010000000001",rowMap.get("sign_prplclaimloss_8898ac|191ceaa4f73d4c569ab19b9a02f15852_scn"));


        /**
         * physical的CLAIM_DWD_UNDECIDED_LESS1W的数据断言
         */
        Map<String, String> physicalRowMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_UNDECIDED_LESS1W", "ada22b|ADFA202033010000000001");

        Assert.assertEquals("0",physicalRowMap.get("car_money"));
        Assert.assertEquals("0",physicalRowMap.get("car_type"));
        Assert.assertEquals("1",physicalRowMap.get("casetp"));
        Assert.assertEquals("0",physicalRowMap.get("claim_money"));
        Assert.assertEquals("0",physicalRowMap.get("claim_type"));
        Assert.assertEquals("2020-05-28 18:18:59",physicalRowMap.get("claimdate"));
        Assert.assertEquals("ADFA202033010000000001",physicalRowMap.get("claimno"));
        Assert.assertEquals("35010000",physicalRowMap.get("comcode"));
        Assert.assertEquals("0",physicalRowMap.get("less1wType"));
        Assert.assertEquals("",physicalRowMap.get("mobile"));
        Assert.assertEquals("D",physicalRowMap.get("operationType"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("1",physicalRowMap.get("opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("0",physicalRowMap.get("opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("U",physicalRowMap.get("ori_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("I",physicalRowMap.get("ori_opertype_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("0",physicalRowMap.get("person_money"));
        Assert.assertEquals("0",physicalRowMap.get("person_type"));
        Assert.assertEquals("0",physicalRowMap.get("property_money"));
        Assert.assertEquals("0",physicalRowMap.get("property_type"));
        Assert.assertEquals("4",physicalRowMap.get("prplclaim_sumclaim"));
        Assert.assertEquals("A000146313225901890000605197_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628_0",physicalRowMap.get("scn_opertype_tab_clmbusi_prplregist_prplregist"));

        Assert.assertEquals("A000146313225901890000605197",physicalRowMap.get("scn_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("A000146313194649820000009478",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("A000146313979582560001338509",physicalRowMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("A000146313223919970000563170",physicalRowMap.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000000000000001608550465044",physicalRowMap.get("scn_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("A000146313194557360000005628",physicalRowMap.get("scn_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("581b22|6201110001",physicalRowMap.get("sk_tab_clmbusi_prpduser_prpduser"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
        Assert.assertEquals("e5b438|G202008190000000000001",physicalRowMap.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
        Assert.assertEquals("ada22b|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaim_prplclaim"));
        Assert.assertEquals("598cbf|R1FA320200000000381001|ADFA202033010000000001",physicalRowMap.get("sk_tab_clmbusi_prplclaimloss_sign_prplclaimloss_sign"));
        Assert.assertEquals("9982d1|R1FA320200000000381001",physicalRowMap.get("sk_tab_clmbusi_prplregist_prplregist"));
        Assert.assertEquals("CLMBUSI",physicalRowMap.get("src_sys"));
        Assert.assertEquals("6201110001",physicalRowMap.get("survey_user_code"));
        Assert.assertEquals("陈伟虹",physicalRowMap.get("survey_user_name"));

    }

}
