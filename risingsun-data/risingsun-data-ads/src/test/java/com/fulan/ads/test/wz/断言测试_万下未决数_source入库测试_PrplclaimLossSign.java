package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class 断言测试_万下未决数_source入库测试_PrplclaimLossSign extends TestBaseWz{
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        Map<String, String> rowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS", "20eb62|492ceaa4f73d4c569ab19b9a02f1584c");

        String lossfeetype_orignal = rowMap.get("lossfeetype_orignal");
        String lossfeetype = rowMap.get("lossfeetype");
        Assert.assertEquals("2",lossfeetype_orignal);
        Assert.assertEquals("1",lossfeetype);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));
        Assert.assertEquals("U",prplclaimlossSumRowMap.get("operationType"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017303",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_scn"));
    }

    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试_人的第二条流水数据_I(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");

        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_I.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("700",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("700",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));


        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("300",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017304",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_scn"));



    }
    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试_人的第二条流水数据_scn变小_抛异常(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");

        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_I.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_scn变小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("700",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("700",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));


        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("300",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017304",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_scn"));



    }



    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试_人的第三条流水数据_I_scn最小(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");

        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_I.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_D.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_3_I_scn最小.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("900",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("900",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));


        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("300",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_lossfeetype"));
        Assert.assertEquals("D",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017304",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_scn"));


        /**
         * 人的第三条流水数据断言
         */
        Assert.assertEquals("500",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017301",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_scn"));

    }

    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试_人的第四条流水数据_I_sumclaim很长(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");

        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_I.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_D.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_3_I_scn最小.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_4_I_sumclaim很长.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("900.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("900.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));


        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("300",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_lossfeetype"));
        Assert.assertEquals("D",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017304",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_scn"));


        /**
         * 人的第三条流水数据断言
         */
        Assert.assertEquals("500",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017301",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_scn"));

        /**
         * 人的第四条流水数据断言
         */
        Assert.assertEquals("0.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017300",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_scn"));

    }

    @Test
    public void 冒烟测试_PrplclaimLossSign入库测试_人的第五条流水数据_I_sumclaim为负数(){
        HbaseOperation.deleteRow(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");

        String systemCode="CLMBUSI";
        String[] testDateFileName ={
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_1.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_I.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_2_D.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_3_I_scn最小.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_4_I_sumclaim很长.json",
                "万下未决_测试SOURCE_PRPLCLAIMLOSS_人_5_I_sumclaim为负数.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

        Map<String, String> prplclaimlossSumRowMap = HbaseOperation.getRowMap(Constants.SOURCE_PARTION + "CLMBUSI_PRPLCLAIMLOSS_SIGN", "58abfa|RDFA320200000017371358|ADFA202036010000042953");
        Assert.assertEquals("RDFA320200000017371358",prplclaimlossSumRowMap.get("registno"));
        Assert.assertEquals("ADFA202036010000042953",prplclaimlossSumRowMap.get("claimno"));

        Assert.assertEquals("1",prplclaimlossSumRowMap.get("person_type"));
        Assert.assertEquals("899.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("person_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("car_money"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_type"));
        Assert.assertEquals("0",prplclaimlossSumRowMap.get("property_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("claim_type"));
        Assert.assertEquals("899.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("claim_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("less1wType"));

        /**
         * 人的第一条流水数据断言
         */
        Assert.assertEquals("400",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_operation_type"));
        Assert.assertEquals("2",prplclaimlossSumRowMap.get("sign_prplclaimloss_20eb62|492ceaa4f73d4c569ab19b9a02f1584c_ori_lossfeetype"));


        /**
         * 人的第二条流水数据断言
         */
        Assert.assertEquals("300",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_lossfeetype"));
        Assert.assertEquals("D",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017304",prplclaimlossSumRowMap.get("sign_prplclaimloss_c8a613|492ceaa4f73d4c569ab19b9a02f1584d_scn"));


        /**
         * 人的第三条流水数据断言
         */
        Assert.assertEquals("500",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017301",prplclaimlossSumRowMap.get("sign_prplclaimloss_d88f51|492ceaa4f73d4c569ab19b9a02f1584e_scn"));

        /**
         * 人的第四条流水数据断言
         */
        Assert.assertEquals("0.124351413413091835135103420973913092803563561",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017300",prplclaimlossSumRowMap.get("sign_prplclaimloss_803316|492ceaa4f73d4c569ab19b9a02f1584f_scn"));

        /**
         * 人的第五条流水数据断言
         */
        Assert.assertEquals("-1",prplclaimlossSumRowMap.get("sign_prplclaimloss_d3686b|492ceaa4f73d4c569ab19b9a02f1584p_money"));
        Assert.assertEquals("1",prplclaimlossSumRowMap.get("sign_prplclaimloss_d3686b|492ceaa4f73d4c569ab19b9a02f1584p_lossfeetype"));
        Assert.assertEquals("I",prplclaimlossSumRowMap.get("sign_prplclaimloss_d3686b|492ceaa4f73d4c569ab19b9a02f1584p_operation_type"));
        Assert.assertEquals("3",prplclaimlossSumRowMap.get("sign_prplclaimloss_d3686b|492ceaa4f73d4c569ab19b9a02f1584p_ori_lossfeetype"));
        Assert.assertEquals("A000000000000000000000017299",prplclaimlossSumRowMap.get("sign_prplclaimloss_d3686b|492ceaa4f73d4c569ab19b9a02f1584p_scn"));

    }




}
