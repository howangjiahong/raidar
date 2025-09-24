package com.fulan.ads.test.ly;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.RealHbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class Test_APPROVED_UNADJUSTED_OVER24 extends TestBase {

    @Before
    public void delete() {
        System.setProperty("env", "local");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","84e201|24REG0002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLREGIST_INDEX_M","84e201|24REG0002");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM","c5b15e|24CLA000CI");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_2","84e201|24REG0002|c5b15e|24CLA000CI");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_1","3e40e5|24REG0002|24CLA000CI|c5b15e|24CLA000CI");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM","9d8a63|24CLA0002BI");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_2","84e201|24REG0002|9d8a63|24CLA0002BI");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_1","e51669|24REG0002|24CLA0002BI|9d8a63|24CLA0002BI");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","0e70fc|24h0002PRPLCLAIMLOSS");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","8e43d3|24h0003PRPLCLAIMLOSS");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS","4b4d6b|24h0004PRPLCLAIMLOSS");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","e51669|24REG0002|24CLA0002BI");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN","3e40e5|24REG0002|24CLA000CI");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED","84e201|24REG0002");

    }

    /**
     * 只有车---非人伤  人伤标识为0
     */

    @Test
    public void TEST_SIGN_SAVE_SUCCESS() {
        System.setProperty("env", "local");

        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_车.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //估损明细表-源表
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','0e70fc|24h0002PRPLCLAIMLOSS'
        String oriClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_key = "0e70fc|24h0002PRPLCLAIMLOSS";
        Map<String,String> oriClaim_Map = HbaseOperation.getRowMap(oriClaim_Name,oriClaim_key);
        MatcherAssert.assertThat(oriClaim_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));
        //估损明细表 源表类型标识
        MatcherAssert.assertThat(oriClaim_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype_orignal"),Matchers.is("0"));
        //估损明细表 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype"),Matchers.is("3"));
        //估损明细表-中间表类型标识

        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("0"));

    }


    /**
     * 人车     人伤标识为1
     */
    @Test
    public void TEST_PERSEN_CAR_SIGN_SAVE_SUCCESS() {

        System.setProperty("env", "local");


        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_人车.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //估损明细表-源表 车
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','0e70fc|24h0002PRPLCLAIMLOSS'
        String oriClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_key = "0e70fc|24h0002PRPLCLAIMLOSS";
        Map<String,String> oriClaim_Map = HbaseOperation.getRowMap(oriClaim_Name,oriClaim_key);
        MatcherAssert.assertThat(oriClaim_Map, Matchers.notNullValue());

        //估损明细表-源表 人
        String oriClaim_PER_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PER_key = "8e43d3|24h0003PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PER_Map = HbaseOperation.getRowMap(oriClaim_PER_Name,oriClaim_PER_key);
        MatcherAssert.assertThat(oriClaim_PER_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));
        //估损明细表 车 源表类型标识
        MatcherAssert.assertThat(oriClaim_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype_orignal"),Matchers.is("0"));
        //估损明细表 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype"),Matchers.is("3"));

        //估损明细表 人 源表类型标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype_orignal"),Matchers.is("2"));
        //估损明细表 人 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype"),Matchers.is("1"));


        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("1"));





    }



    /**
     * 人车财     人伤标识为1
     */
    @Test
    public void TEST_PERSEN_CAR_PRO_SIGN_SAVE_SUCCESS() {

        System.setProperty("env", "local");


        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_人车财.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //估损明细表-源表 车
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','0e70fc|24h0002PRPLCLAIMLOSS'
        String oriClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_key = "0e70fc|24h0002PRPLCLAIMLOSS";
        Map<String,String> oriClaim_Map = HbaseOperation.getRowMap(oriClaim_Name,oriClaim_key);
        MatcherAssert.assertThat(oriClaim_Map, Matchers.notNullValue());

        //估损明细表-源表 人
        String oriClaim_PER_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PER_key = "8e43d3|24h0003PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PER_Map = HbaseOperation.getRowMap(oriClaim_PER_Name,oriClaim_PER_key);
        MatcherAssert.assertThat(oriClaim_PER_Map, Matchers.notNullValue());

        //估损明细表-源表 财
        String oriClaim_PRO_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PRO_key = "4b4d6b|24h0004PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PRO_Map = HbaseOperation.getRowMap(oriClaim_PRO_Name,oriClaim_PRO_key);
        MatcherAssert.assertThat(oriClaim_PRO_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));
        //估损明细表 车 源表类型标识
        MatcherAssert.assertThat(oriClaim_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype_orignal"),Matchers.is("0"));
        //估损明细表 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype"),Matchers.is("3"));

        //估损明细表 人 源表类型标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype_orignal"),Matchers.is("2"));
        //估损明细表 人 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype"),Matchers.is("1"));

        //估损明细表 财 源表类型标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("claimno"),Matchers.is("24CLA000CI"));
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype_orignal"),Matchers.is("1"));
        //估损明细表 财 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype"),Matchers.is("2"));


        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("1"));





    }



    /**
     * 人车财  人的金额小于0   人伤标识为0 非人伤
     */
    @Test
    public void TEST_PERSENMONEYLESS0_CAR_PRO_SIGN_SAVE_SUCCESS() {

        System.setProperty("env", "local");


        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_人车财_人的金额小于0.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //估损明细表-源表 车
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','0e70fc|24h0002PRPLCLAIMLOSS'
        String oriClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_key = "0e70fc|24h0002PRPLCLAIMLOSS";
        Map<String,String> oriClaim_Map = HbaseOperation.getRowMap(oriClaim_Name,oriClaim_key);
        MatcherAssert.assertThat(oriClaim_Map, Matchers.notNullValue());
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','8e43d3|24h0003PRPLCLAIMLOSS'
        //估损明细表-源表 人
        String oriClaim_PER_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PER_key = "8e43d3|24h0003PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PER_Map = HbaseOperation.getRowMap(oriClaim_PER_Name,oriClaim_PER_key);
        MatcherAssert.assertThat(oriClaim_PER_Map, Matchers.notNullValue());

        //估损明细表-源表 财
        String oriClaim_PRO_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PRO_key = "4b4d6b|24h0004PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PRO_Map = HbaseOperation.getRowMap(oriClaim_PRO_Name,oriClaim_PRO_key);
        MatcherAssert.assertThat(oriClaim_PRO_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));
        //估损明细表 车 源表类型标识
        MatcherAssert.assertThat(oriClaim_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype_orignal"),Matchers.is("0"));
        //估损明细表 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype"),Matchers.is("3"));

        //估损明细表 人 源表类型标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype_orignal"),Matchers.is("2"));
        //估损明细表 人 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype"),Matchers.is("1"));
        MatcherAssert.assertThat(oriClaim_PER_Map.get("sumclaim"),Matchers.is("-300"));

        //估损明细表 财 源表类型标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("claimno"),Matchers.is("24CLA000CI"));
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype_orignal"),Matchers.is("1"));
        //估损明细表 财 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype"),Matchers.is("2"));


        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("0"));





    }



    /**
     * 车财     人伤标识为0
     */
    @Test
    public void TEST_CAR_PRO_SIGN_SAVE_SUCCESS() {

        System.setProperty("env", "local");


        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_车财.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //估损明细表-源表 车
//        get 'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS','0e70fc|24h0002PRPLCLAIMLOSS'
        String oriClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_key = "0e70fc|24h0002PRPLCLAIMLOSS";
        Map<String,String> oriClaim_Map = HbaseOperation.getRowMap(oriClaim_Name,oriClaim_key);
        MatcherAssert.assertThat(oriClaim_Map, Matchers.notNullValue());


        //估损明细表-源表 财
        String oriClaim_PRO_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PRO_key = "4b4d6b|24h0004PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PRO_Map = HbaseOperation.getRowMap(oriClaim_PRO_Name,oriClaim_PRO_key);
        MatcherAssert.assertThat(oriClaim_PRO_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));
        //估损明细表 车 源表类型标识
        MatcherAssert.assertThat(oriClaim_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype_orignal"),Matchers.is("0"));
        //估损明细表 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_Map.get("lossfeetype"),Matchers.is("3"));


        //估损明细表 财 源表类型标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("claimno"),Matchers.is("24CLA000CI"));
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype_orignal"),Matchers.is("1"));
        //估损明细表 财 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PRO_Map.get("lossfeetype"),Matchers.is("2"));


        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("0"));





    }


    /**
     * 车先入库，物理表标识为非人伤0，人的数据后入库，物理表标识为人伤1
     */
    @Test
    public void TEST_PERSON_AFTER_CAR(){
        //车以及相关表先入库
        TEST_SIGN_SAVE_SUCCESS();

        System.setProperty("env", "local");

        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_单人.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


        //估损明细表-源表 人
        String oriClaim_PER_Name="CB_ZJC:CLMBUSI_PRPLCLAIMLOSS";
        String oriClaim_PER_key = "8e43d3|24h0003PRPLCLAIMLOSS";
        Map<String,String> oriClaim_PER_Map = HbaseOperation.getRowMap(oriClaim_PER_Name,oriClaim_PER_key);
        MatcherAssert.assertThat(oriClaim_PER_Map, Matchers.notNullValue());

        //估损明细表-中间表
//        'CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN','c41422|24REG0001|24CLA000BI'
        String claim_sign_tablename = "CB_ZJC:CLMBUSI_PRPLCLAIMLOSS_SIGN";
        String claim_sign_key = "e51669|24REG0002|24CLA0002BI";
        Map<String,String> claim_sign_Map = HbaseOperation.getRowMap(claim_sign_tablename,claim_sign_key);
        MatcherAssert.assertThat(claim_sign_Map, Matchers.notNullValue());


        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());


        //估损明细表 人 源表类型标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("claimno"),Matchers.is("24CLA0002BI"));
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype_orignal"),Matchers.is("2"));
        //估损明细表 人 枚举值转换后的标识
        MatcherAssert.assertThat(oriClaim_PER_Map.get("lossfeetype"),Matchers.is("1"));


        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("1"));

    }


    /**
     * 没有关联到,即没有人车财 标识为空""
     */
    @Test
    public void TEST_NOT_lossfeetype(){

        System.setProperty("env", "local");

        String system = "CLMBUSI";
        String[] testDateFileName = {"核损代理算非人伤超24h_nothing.json"};
        List<String> jsonList = super.preapreTestData(system, testDateFileName);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });

        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());

        //案件表
//        'CB_ZJC:CLMBUSI_PRPLREGIST','84e201|24REG0002'
        String prplregis_TableName="CB_ZJC:CLMBUSI_PRPLREGIST";
        String prplregiskey = "84e201|24REG0002";
        Map<String,String> prplregistMap = HbaseOperation.getRowMap(prplregis_TableName,prplregiskey);
        MatcherAssert.assertThat(prplregistMap, Matchers.notNullValue());

        //立案表CI
//        PRPLCLAIM:c5b15e|24CLA000CI
        String prplClaim_Name="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key = "c5b15e|24CLA000CI";
        Map<String,String> prplClaimMap = HbaseOperation.getRowMap(prplClaim_Name,prplClaim_key);
        MatcherAssert.assertThat(prplClaimMap, Matchers.notNullValue());
        //立案表BI
//        CB_ZJC:CLMBUSI_PRPLCLAIM:9d8a63|24CLA0002BI
        String prplClaim_Name2="CB_ZJC:CLMBUSI_PRPLCLAIM";
        String prplClaim_key2 = "9d8a63|24CLA0002BI";
        Map<String,String> prplClaimMap2 = HbaseOperation.getRowMap(prplClaim_Name2,prplClaim_key2);
        MatcherAssert.assertThat(prplClaimMap2, Matchers.notNullValue());

        //核损待理算DWD表
//        CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED:84e201|24REG0002
        String dwd_tablename = "CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED";
        String dwd_key = "84e201|24REG0002";
        Map<String,String> dwd_Map = HbaseOperation.getRowMap(dwd_tablename,dwd_key);
        MatcherAssert.assertThat(dwd_Map, Matchers.notNullValue());



        //报案号
        MatcherAssert.assertThat(prplregistMap.get("registno"),Matchers.is("24REG0002"));
        //立案号
        MatcherAssert.assertThat(prplClaimMap.get("claimno"), Matchers.is("24CLA000CI"));



        //核损待理算DWD表 非人伤标识      1人伤   0非人伤
        MatcherAssert.assertThat(dwd_Map.get("lossfeetype"),Matchers.is("0"));

    }



}
