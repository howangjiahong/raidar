package com.fulan.ads.test.ly;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.RealHbaseOperation;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class WholeProcessAssertTest_案件清单_ALL extends OdsTestBase {

    @Test
    public void 案件清单字段验证() {

        System.setProperty("env", "local");
        /**
         * 系统号
         */
        String sysCode="CLMBUSI";

        String tableName="T_PUB_POLICY_REGION_CFG";

        /**
         * TOPIC
         */
        String topic = "PL_XS_SYS0001";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "案件清单_T_PUB_POLICY_REGION_CFG_断言验证.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "1");

        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_M","d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZJC:CLMBUSI_T_PUB_POLICY_REGION_CFG","d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_2","d756c6|34011851|d756c6|34011851");
        RealHbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1","0e8466|SD|QD|ZDDD|d756c6|34011851");


        /**
         * 历史数据删除
         */

        List<String> jsonList = super.getOriginalMessage(sysCode, dependDataFileNames);

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        jsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_SYS0001", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
        boolean b = messageProcessService.mainProcess(sysCode, consumerRecordList, batchOffsetInfo);

        /**
         * 断言验证
         */

        //INDEXM表   'CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_M','d756c6|34011851'

        String indexTableName=this.getIndexMTableName(sysCode, tableName);
        System.out.println("-------------INDEX_M验证------------"+indexTableName);
        String indexKey = "d756c6|34011851";
        Map<String,String> indexMap = HbaseOperation.getRowMap(indexTableName,indexKey);
        MatcherAssert.assertThat(indexMap, Matchers.notNullValue());
        MatcherAssert.assertThat(indexMap.get("messagekey"),Matchers.is("d756c6|34011851|A00202009201315052680000000000"));
        MatcherAssert.assertThat(indexMap.get("op_ts"),Matchers.is("2020-09-10 13:15:05.261"));
        MatcherAssert.assertThat(indexMap.get("primarykey"),Matchers.is("34011851"));
        MatcherAssert.assertThat(indexMap.get("scn"),Matchers.is("A00202009201315052680000000000"));

        //source表   'CB_ZJC:CLMBUSI_T_PUB_POLICY_REGION_CFG','d756c6|34011851'
        String sourceTableName = this.getSourceHBaseTableName(sysCode,tableName);
        System.out.println("-------------source验证------------"+sourceTableName);
        String sourceKey = "d756c6|34011851";
        Map<String,String> sourceMap = HbaseOperation.getRowMap(sourceTableName,sourceKey);
        MatcherAssert.assertThat(sourceMap, Matchers.notNullValue());
        MatcherAssert.assertThat(sourceMap.get("accidentno"),Matchers.is("acc555"));
        MatcherAssert.assertThat(sourceMap.get("city_code"),Matchers.is("QD"));
        MatcherAssert.assertThat(sourceMap.get("county_code"),Matchers.is("ZDDD"));
        MatcherAssert.assertThat(sourceMap.get("createtime"),Matchers.is("2020-09-10 13:15:05.261"));
        MatcherAssert.assertThat(sourceMap.get("inbox"),Matchers.is("USER555"));
        MatcherAssert.assertThat(sourceMap.get("isphonestraight"),Matchers.is("22"));
        MatcherAssert.assertThat(sourceMap.get("accidentno"),Matchers.is("acc555"));
        MatcherAssert.assertThat(sourceMap.get("comcode"),Matchers.is("34011851"));
        MatcherAssert.assertThat(sourceMap.get("effective"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceMap.get("lat"),Matchers.is("567.890"));
        MatcherAssert.assertThat(sourceMap.get("lng"),Matchers.is("123.456"));
        MatcherAssert.assertThat(sourceMap.get("mobile"),Matchers.is("1388888888888"));
        MatcherAssert.assertThat(sourceMap.get("operationType"),Matchers.is("I"));
        MatcherAssert.assertThat(sourceMap.get("scn"),Matchers.is("A00202009201315052680000000000"));
        MatcherAssert.assertThat(sourceMap.get("scn_original"),Matchers.is("20200920131505268"));
        MatcherAssert.assertThat(sourceMap.get("sign_status"),Matchers.is("5"));
        MatcherAssert.assertThat(sourceMap.get("survey_user_code"),Matchers.is("USER555"));
        MatcherAssert.assertThat(sourceMap.get("tableName"),Matchers.is("T_PUB_POLICY_REGION_CFG"));
        MatcherAssert.assertThat(sourceMap.get("usercode"),Matchers.is("USER555"));

        MatcherAssert.assertThat(sourceMap.get("mess_before_key"),Matchers.is(""));
        MatcherAssert.assertThat(sourceMap.get("mess_key"),Matchers.is("d756c6|34011851|A00202009201315052680000000000"));
        MatcherAssert.assertThat(sourceMap.get("priority"),Matchers.is("A00"));

        //soure索引表
        //'CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_2','d756c6|34011851|d756c6|34011851'
        String sourceIndexTable2 = this.getSourceIndexHBaseTableName(sysCode,tableName+"_INDEX_2");
        System.out.println("-------------source索引2验证------------"+sourceIndexTable2);
        String index2Key = "d756c6|34011851|d756c6|34011851";
        Map<String,String> sourceIndex2lMap = HbaseOperation.getRowMap(sourceIndexTable2,index2Key);
        MatcherAssert.assertThat(sourceIndex2lMap, Matchers.notNullValue());
        MatcherAssert.assertThat(sourceIndex2lMap.get("effective"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceIndex2lMap.get("operationType"),Matchers.is("I"));
        MatcherAssert.assertThat(sourceIndex2lMap.get("org_code"),Matchers.is("34011851"));
        MatcherAssert.assertThat(sourceIndex2lMap.get("scn"),Matchers.is("A00202009201315052680000000000"));
        MatcherAssert.assertThat(sourceIndex2lMap.get("source_key"),Matchers.is("d756c6|34011851"));


        //'CB_ZYY_ZHLP:IDX_CLMBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1','0e8466|SD|QD|ZDDD|d756c6|34011851'
        String sourceIndexTable1 = this.getSourceIndexHBaseTableName(sysCode,tableName+"_INDEX_1");
        System.out.println("-------------source索引1验证------------"+sourceIndexTable1);

        String index1Key = "0e8466|SD|QD|ZDDD|d756c6|34011851";
        Map<String,String> sourceIndex1lMap = HbaseOperation.getRowMap(sourceIndexTable1,index1Key);
        MatcherAssert.assertThat(sourceIndex1lMap, Matchers.notNullValue());
        MatcherAssert.assertThat(sourceIndex1lMap.get("city_code"),Matchers.is("QD"));
        MatcherAssert.assertThat(sourceIndex1lMap.get("county_code"),Matchers.is("ZDDD"));
        MatcherAssert.assertThat(sourceIndex1lMap.get("province_code"),Matchers.is("SD"));
        MatcherAssert.assertThat(sourceIndex1lMap.get("scn"),Matchers.is("A00202009201315052680000000000"));
        MatcherAssert.assertThat(sourceIndex1lMap.get("source_key"),Matchers.is("d756c6|34011851"));


//
//        //物理表
//        //'CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO','d2e7b5|reg003'
//        System.out.println("-------------物理表验证------------CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO");
//        Map<String,String> physicalMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","d2e7b5|reg003");
//        MatcherAssert.assertThat(physicalMap, Matchers.notNullValue());
//        MatcherAssert.assertThat(physicalMap.get("registno"),Matchers.is("reg003"));
//        MatcherAssert.assertThat(physicalMap.get("checkercode"),Matchers.is("user003"));
//        MatcherAssert.assertThat(physicalMap.get("damageaddressx"),Matchers.is("147.258"));
//        MatcherAssert.assertThat(physicalMap.get("damageaddressy"),Matchers.is("852.963"));
//        MatcherAssert.assertThat(physicalMap.get("damageareacity"),Matchers.is("QD"));
//        MatcherAssert.assertThat(physicalMap.get("damageareadistrict"),Matchers.is("ZDDD"));
//        MatcherAssert.assertThat(physicalMap.get("damageareaprovince"),Matchers.is("SD"));
//
//        //组合字段
//        MatcherAssert.assertThat(physicalMap.get("report_date"),Matchers.is("20200910"));
//        MatcherAssert.assertThat(physicalMap.get("report_time"),Matchers.is("2020-09-10 13:15:05.261"));

//        //汇总表
//        //'LP_DWS:CLAIM_DWS_RP_DAY_HOUR_NUM','7db36a|20200910|13:15:05.261|34011851'
//        System.out.println("-------------汇总表验证----CB_ZYY_ZHLP:CLAIM_DWS_RP_DAY_HOUR_NUM-------");
//        Map<String,String> sum_hour_Map = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_RP_DAY_HOUR_NUM","7db36a|20200910|13:15:05.261|34011851");
//        MatcherAssert.assertThat(sum_hour_Map, Matchers.notNullValue());
//        MatcherAssert.assertThat(sum_hour_Map.get("comcode"),Matchers.is("34011851"));
//        MatcherAssert.assertThat(sum_hour_Map.get("report_hour"),Matchers.is("13:15:05.261"));
//        MatcherAssert.assertThat(sum_hour_Map.get("report_year"),Matchers.is("20200910"));
////        MatcherAssert.assertThat(sum_hour_Map.get("regist_num"),Matchers.is("20200910"));
//
//
//        //'LP_DWS:CLAIM_DWS_OCCUR_REGIST_DAY_NUM','7db36a|20200910|34011851'
//        System.out.println("-------------汇总表验证----CB_ZYY_ZHLP:CLAIM_DWS_OCCUR_REGIST_DAY_NUM-------");
//        Map<String,String> sum_day_Map = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_OCCUR_REGIST_DAY_NUM","7db36a|20200910|34011851");
//        MatcherAssert.assertThat(sum_day_Map, Matchers.notNullValue());
//        MatcherAssert.assertThat(sum_hour_Map.get("comcode"),Matchers.is("34011851"));
//        MatcherAssert.assertThat(sum_hour_Map.get("report_year"),Matchers.is("20200910"));


    }

}
