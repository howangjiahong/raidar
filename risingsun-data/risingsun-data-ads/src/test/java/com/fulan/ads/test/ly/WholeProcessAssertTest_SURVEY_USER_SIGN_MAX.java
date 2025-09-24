package com.fulan.ads.test.ly;

import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.RealHbaseOperation;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;


import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class WholeProcessAssertTest_SURVEY_USER_SIGN_MAX extends OdsTestBase {

    protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
    protected IBaseDao baseDao=new BaseHBaseDaoImpl();
    protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
    protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();

    @Test
    public void SURVEY_USER_SIGN() {

        System.setProperty("env", "local");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","200046|kcy002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","200046|kcy002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","00046|kcy002|200046|kcy002");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","200046|kcy002");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","d756c6|34011851");



        /**
         * 系统号
         */
        String sysCode="YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "PL_XS_SYS0001";


        String tableName="MC_SURVEY_USER_SIGN_LOG";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "勘察员基本信息_MC_SURVEY_USER_SIGN_LOG_断言验证.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "1");

        List<String> jsonList = super.getOriginalMessage(sysCode, dependDataFileNames);

        String indexTableName=this.getIndexMTableName(sysCode, tableName);
        String indexKey = "200046|kcy002";
        String sourceTableName = this.getSourceHBaseTableName(sysCode,tableName);
        String sourcekey = indexKey;
        String sourceMaxTable = this.getSourceHBaseTableName(sysCode,"MAX_"+tableName);
        String maxkey = "200046|kcy002";
        String sourceMaxIndexTable = this.getSourceIndexHBaseTableName(sysCode,"MAX_"+tableName+"_INDEX_1");
        String maxIndexkey = "200046|kcy002|200046|kcy002";



//        CLAIM_DWD_MAX_SURVEY_USER_SIGN:200046|kcy002

        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         * 断言验证
         */

        //INDEXM表   'CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","200046|kcy002'
        Map<String,String> indexMap = HbaseOperation.getRowMap(indexTableName,indexKey);
        System.out.println("-------------INDEX:"+indexTableName);
        MatcherAssert.assertThat(indexMap, Matchers.notNullValue());
        MatcherAssert.assertThat(indexMap.get("priority"),Matchers.is("A00"));
        MatcherAssert.assertThat(indexMap.get("messagekey"),Matchers.is("200046|kcy002|A00302009101315052620000000000"));
        MatcherAssert.assertThat(indexMap.get("op_ts"),Matchers.is("20200910131505262"));
        MatcherAssert.assertThat(indexMap.get("primarykey"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(indexMap.get("scn"),Matchers.is("A00302009101315052620000000000"));

        //source表    'CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","200046|kcy002'
        Map<String,String> sourceMap = HbaseOperation.getRowMap(sourceTableName,sourcekey);
        System.out.println("-------------SOURCE:"+sourceTableName);
        MatcherAssert.assertThat(sourceMap, Matchers.notNullValue());
        MatcherAssert.assertThat(sourceMap.get("comcode"),Matchers.is("34011851"));
        MatcherAssert.assertThat(sourceMap.get("create_time"),Matchers.is("2020-09-20 13:15:05.262"));
        MatcherAssert.assertThat(sourceMap.get("effective"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceMap.get("lat"),Matchers.is("567.890"));
        MatcherAssert.assertThat(sourceMap.get("lng"),Matchers.is("123.456"));
        MatcherAssert.assertThat(sourceMap.get("mobile"),Matchers.is("1388888888888"));
        MatcherAssert.assertThat(sourceMap.get("operationType"),Matchers.is("I"));
        MatcherAssert.assertThat(sourceMap.get("scn"),Matchers.is("A00302009101315052620000000000"));
        MatcherAssert.assertThat(sourceMap.get("scn_original"),Matchers.is("30200910131505262"));
        MatcherAssert.assertThat(sourceMap.get("sign_status"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceMap.get("survey_user_code"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(sourceMap.get("survey_user_sign_log_id"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(sourceMap.get("tableName"),Matchers.is("MC_SURVEY_USER_SIGN_LOG"));
        MatcherAssert.assertThat(sourceMap.get("usercode"),Matchers.is("kcy002"));
        //source技术字段
        MatcherAssert.assertThat(sourceMap.get("max_mc_survey_user_sign_log_key"),Matchers.is("200046|kcy002"));
        MatcherAssert.assertThat(sourceMap.get("max_mc_survey_user_sign_log_scn"),Matchers.is("A000016005789052620000000000"));
        MatcherAssert.assertThat(sourceMap.get("mess_key"),Matchers.is("200046|kcy002|A00302009101315052620000000000"));
        MatcherAssert.assertThat(sourceMap.get("priority"),Matchers.is("A00"));

        //soure索引表--暂时无


        //MAX表    'CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","200046|kcy002'
        Map<String,String> sourceMaxMap = HbaseOperation.getRowMap(sourceMaxTable,maxkey);
        System.out.println("-------------MAX:"+sourceMaxTable);
        MatcherAssert.assertThat(sourceMaxMap, Matchers.notNullValue());
        MatcherAssert.assertThat(sourceMaxMap.get("comcode"),Matchers.is("34011851"));
        MatcherAssert.assertThat(sourceMaxMap.get("create_time"),Matchers.is("2020-09-20 13:15:05.262"));
        MatcherAssert.assertThat(sourceMaxMap.get("effective"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceMaxMap.get("lat"),Matchers.is("567.890"));
        MatcherAssert.assertThat(sourceMaxMap.get("lng"),Matchers.is("123.456"));
        MatcherAssert.assertThat(sourceMaxMap.get("mobile"),Matchers.is("1388888888888"));
        MatcherAssert.assertThat(sourceMaxMap.get("operationType"),Matchers.is("I"));
        MatcherAssert.assertThat(sourceMaxMap.get("scn"),Matchers.is("A000016005789052620000000000"));
        MatcherAssert.assertThat(sourceMaxMap.get("scn_original"),Matchers.is("30200910131505262"));
        MatcherAssert.assertThat(sourceMaxMap.get("sign_status"),Matchers.is("1"));
        MatcherAssert.assertThat(sourceMaxMap.get("survey_user_code"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(sourceMaxMap.get("survey_user_sign_log_id"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(sourceMaxMap.get("tableName"),Matchers.is("MAX_MC_SURVEY_USER_SIGN_LOG"));
        MatcherAssert.assertThat(sourceMaxMap.get("usercode"),Matchers.is("kcy002"));
        MatcherAssert.assertThat(sourceMaxMap.get("priority"),Matchers.is("A00"));


//        CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN:200046|kcy002
        Map<String,String> dwdMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","200046|kcy002");
        MatcherAssert.assertThat(sourceMaxMap, Matchers.notNullValue());


//        CLAIM_DWS_ONLINE_CHECK_PPLNUM:d756c6|34011851
        Map<String,String> dwsMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","d756c6|34011851");
    }

}
