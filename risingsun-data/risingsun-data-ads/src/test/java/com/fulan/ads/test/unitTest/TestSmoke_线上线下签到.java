package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_线上线下签到
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/11 16:11
 * @VSERSION 1.0
 **/
public class TestSmoke_线上线下签到  extends OdsTestBase {
    IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();

    @Test
    public void test_线下签到(){
        /**
         * 删除旧数据
         *
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_M","000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","847a65|1069321");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_INDEX_M","000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_M","4bdbde|冀F87JN7");

        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","847a65|1069321");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","4bdbde|冀F87JN7");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","1cc6f9|13011104|000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","000bc0|8000850903|847a65|1069321");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_1","000bc0|8000850903|4bdbde|冀F87JN7");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","000bc0|8000850903");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_CAR_SIGN","4bdbde|冀F87JN7|13011104");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","1cc6f9|13011104");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_CARNUM","1cc6f9|13011104");

        /**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "CLMBUSI_PRPDUSER_线上线下.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        sysCode="YDLPBUSI";
        dependDataFileNames[0]= "YDLPBUSI_线上线下签到.json";
        dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         * 验证
         */

        Map<String,String> CLMBUSI_PRPDUSER=HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPDUSER","000bc0|8000850903");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("accountcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("address"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("age"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assesscompanycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assessorcertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("authenticrank"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("birthday"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("checkyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("codeflag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("comcode"),"13011104");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("companyyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("contractype"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("countrycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("createdate"),"2020-07-08 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("currentyearintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("defeatlogtimes"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("effective"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("email"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("evaluationgrade"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertback"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertfieldcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("fallback"),"0");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("faxnumber"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("firstlogin"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("flag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("goodkind"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifynumber"),"130633199710265290");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifytype"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("index_m_key"),"000bc0|8000850903");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("inserttimeforhis"),"2020-07-04 02:00:25");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("isnationwide"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("jobrank"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loaderTime"),"2020-09-13 20:07:42");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("locktime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loginsystem"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("makecom"),"13011104");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("marriage"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_before_key"),"000bc0|8000850903|A000104365364737120001353892");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_key"),"000bc0|8000850903|A000104365364737120001353892");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mobile"),"17692568026");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("nationality"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("newusercode"),"8000850903");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldpassword"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldusercode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("opTs"),"2020-09-13 20:07:40");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operatetimeforhis"),"2020-09-13 20:07:40");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operationType"),"U");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("outpositiontime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("owner"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("partintime"),"2020-06-22 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("password"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordexpiredate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordsetdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("phone"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("position"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionstatus"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postalcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority"),"A00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority_original"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("professionalno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rowid"),"AAAeWoACzAADYqWAAK");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn"),"A000104365364737120001353892");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn_original"),"10436536473712");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seal"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seqid"),"1353892");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("servicearea"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("sex"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("signstatus"),"4");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tableName"),"PRPDUSER");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlecode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlelevel"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlename"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("totalintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tranid"),"7318413825314380");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usercode"),"8000850903");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("userename"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("username"),"车建磊");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usertype"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validstatus"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("vocationcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workphone"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workyear"),"");


        Map<String,String> YDLPBUSI_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lat"),"38.869734");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"冀F87JN7");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lng"),"115.468413");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("location"),"河北省保定市竞秀区朝阳南大街靠近中国农业银行(保定朝阳支行)");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_key"),"000bc0|8000850903");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_key"),"4bdbde|冀F87JN7");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_scn"),"A000016103257210000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_scn"),"A000016103257210000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"847a65|1069321|A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1610325721868");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000850903");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"车建磊");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1069321");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");

        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","000bc0|8000850903");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lat"),"38.869734");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"冀F87JN7");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lng"),"115.468413");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("location"),"河北省保定市竞秀区朝阳南大街靠近中国农业银行(保定朝阳支行)");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"847a65|1069321|A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016103257210000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1610325721868");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_key"),"847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_scn"),"A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000850903");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"车建磊");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");

        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","4bdbde|冀F87JN7");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("create_time"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("index_m_key"),"847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lat"),"38.869734");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("license_no"),"冀F87JN7");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lng"),"115.468413");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("loaderTime"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("location"),"河北省保定市竞秀区朝阳南大街靠近中国农业银行(保定朝阳支行)");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_key"),"000bc0|8000850903");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_scn"),"A000016103257210000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_key"),"847a65|1069321|A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("opTs"),"2021-01-11 08:42:01");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn"),"A000016103257210000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn_original"),"1610325721868");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_key"),"847a65|1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_scn"),"A000016103257218680000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_code"),"8000850903");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_name"),"车建磊");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_sign_log_id"),"1069321");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tranid"),"");

        /**
         * 判定dwd
         */
        Map<String,String> CLAIM_DWD_MAX_SURVEY_USER_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("latitude"),"38.869734");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("longitude"),"115.468413");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("mobile"),"17692568026");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status_original"),"4");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("province_code"),"130000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016103257210000000000000_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016103257210000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_time"),"2021-01-11 08:42:01");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_code"),"8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_name"),"车建磊");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("target_scn_claim_dwd_max_survey_user_sign_1"),"A000016103257210000000000000|A000104365364737120001353892|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");

        /**
         * APP人员签到
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_PPLNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","1cc6f9|13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("province_code"),"130000");

        /**
         * 在线查勘车签到
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_CARNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_CARNUM","1cc6f9|13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("province_code"),"130000");
    }

    @Test
    public void test_线下签退(){
        /**
         * 将APP数据的签退,车牌号置空
         *
         */
        /**
         * 系统号
         */
        String sysCode="YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "YDLPBUSI_线上线下签到_签退.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         * dwd 数据校验
         */
        Map<String,String> CLAIM_DWD_MAX_SURVEY_USER_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("latitude"),"38.869734");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("longitude"),"115.468413");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("mobile"),"17692568026");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status_original"),"4");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("province_code"),"130000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016103617210000000000000_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016103617210000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_status"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_time"),"2021-01-11 18:42:01");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_1cc6f9|13011104_s1s_online_num"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_1cc6f9|13011104_s1s_online_num_s1s_name"),"online_num");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_1cc6f9|13011104_s1s_online_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_code"),"8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_name"),"车建磊");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("target_scn_claim_dwd_max_survey_user_sign_1"),"A000016103617210000000000000|A000104365364737120001353892|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");

        Map<String,String> CLAIM_DWD_MAX_SURVEY_CAR_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_CAR_SIGN","4bdbde|冀F87JN7|13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("licenseno"),"冀F87JN7");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("operationType"),"D");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_license_no_max_mc_survey_user_sign_log_license_no"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_license_no_max_mc_survey_user_sign_log_license_no"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("province_code"),"130000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_license_no_max_mc_survey_user_sign_log_license_no"),"A000016103617210000000000000_1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104365364737120001353892");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_license_no_max_mc_survey_user_sign_log_license_no"),"A000016103617210000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("sign_status"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("sign_time"),"2021-01-11 18:42:01");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"000bc0|8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_license_no_max_mc_survey_user_sign_log_license_no"),"4bdbde|冀F87JN7");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("survey_user_code"),"8000850903");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("survey_user_name"),"车建磊");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_CAR_SIGN.get("target_scn_claim_dwd_max_survey_car_sign_1"),"A000016103617210000000000000|A000104365364737120001353892|");

        /**
         *   APP 签到人回退
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_PPLNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","1cc6f9|13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online_num"),"0");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("province_code"),"130000");
        /**
         *  APP 签到车回退
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_CARNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_CARNUM","1cc6f9|13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("city_code"),"130600");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode1"),"13000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode2"),"13010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode3"),"13011100");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode4"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode5"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comcode6"),"13011104");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname1"),"河北");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname2"),"河北分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname3"),"河北分公司保定中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname4"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname5"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("comname6"),"保定中心支公司理赔部");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("county_code"),"130602");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("online_num"),"0");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_CARNUM.get("province_code"),"130000");
    }

    @Test
    public void test_线上签到_状态1(){
        /**
         * 删除旧数据
         *
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_M","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","e71801|1034609");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_INDEX_M","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_M","074fbb|陕KNB512");

        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","e71801|1034609");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","074fbb|陕KNB512");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","cc32bf|61010780|6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","6ac5e3|8000555466|e71801|1034609");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_1","6ac5e3|8000555466|074fbb|陕KNB512");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","cc32bf|61010780");

        /**
         * 系统号
         */
        String sysCode="YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "YDLPBUSI_线上线下签到_线上和APP签到.json",
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        sysCode="CLMBUSI";
        dependDataFileNames[0]= "CLMBUSI_PRPDUSER_线上线下_线上签到_状态1.json";
        dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         *  帖源层数据
         */
        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");


        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","074fbb|陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_key"),"6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tranid"),"");

        Map<String,String> YDLPBUSI_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_key"),"6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_key"),"074fbb|陕KNB512");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");

        Map<String,String> CLMBUSI_PRPDUSER=HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPDUSER","6ac5e3|8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("accountcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("address"),"定边县贺圈镇石井子村一组8号");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("age"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assesscompanycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assessorcertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("authenticrank"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("birthday"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("checkyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("codeflag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("comcode"),"61010780");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("companyyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("contractype"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("countrycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("createdate"),"2020-09-24 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("currentyearintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("defeatlogtimes"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("effective"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("email"),"renjhshx@ccic-net.com.cn");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("evaluationgrade"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertback"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertfieldcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("fallback"),"0");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("faxnumber"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("firstlogin"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("flag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("goodkind"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifynumber"),"612726198907251216");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifytype"),"01");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("index_m_key"),"6ac5e3|8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("inserttimeforhis"),"2016-03-29 03:00:25");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("isnationwide"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("jobrank"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loaderTime"),"2020-10-27 09:25:29");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("locktime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loginsystem"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("makecom"),"61010780");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("marriage"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_before_key"),"6ac5e3|8000555466|A000104369524343950106898346");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_key"),"6ac5e3|8000555466|A000104369524343950106898346");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mobile"),"18019291468");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("nationality"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("newusercode"),"8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldpassword"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldusercode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("opTs"),"2020-10-27 09:25:26");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operatetimeforhis"),"2020-10-27 09:25:26");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operationType"),"U");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("outpositiontime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("owner"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("partintime"),"2016-03-28 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("password"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordexpiredate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordsetdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("phone"),"0912-4433123");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("position"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionstatus"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postalcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postcode"),"718600");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority"),"A00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority_original"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("professionalno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rowid"),"AAAeWoAAaAAOshtAAj");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn"),"A000104369524343950106898346");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn_original"),"10436952434395");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seal"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seqid"),"106898346");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("servicearea"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("sex"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("signstatus"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tableName"),"PRPDUSER");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlecode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlelevel"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlename"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("totalintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tranid"),"70087286380859643");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usercode"),"8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("userename"),"Ren Jianhua");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("username"),"任建华");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usertype"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validstatus"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("vocationcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workphone"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workyear"),"");

        /**
         *APP签到 sign_status=1  线上签到 online_sign_status=1，online_sign_status_original=1
         */
        Map<String,String> CLAIM_DWD_MAX_SURVEY_USER_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("latitude"),"37.554898");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("longitude"),"107.61061");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("mobile"),"18019291468");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status_original"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("province_code"),"610000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104369524343950106898346_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104369524343950106898346");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_code"),"8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_name"),"任建华");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("target_scn_claim_dwd_max_survey_user_sign_1"),"A000016096356370000000000000|A000104369524343950106898346|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");

        /**
         * APP签到online_num=1 ,线上签到online2_num=1
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_PPLNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","cc32bf|61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online2_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("province_code"),"610000");

    }

    @Test
    public void test_线上签到_状态3(){
        /**
         * 删除旧数据
         *
         */
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_M","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_M","e71801|1034609");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_INDEX_M","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_M","074fbb|陕KNB512");

        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPDUSER","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","e71801|1034609");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","074fbb|陕KNB512");


        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPDUSER_INDEX_1","cc32bf|61010780|6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MC_SURVEY_USER_SIGN_LOG_INDEX_1","6ac5e3|8000555466|e71801|1034609");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO_INDEX_1","6ac5e3|8000555466|074fbb|陕KNB512");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","6ac5e3|8000555466");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","cc32bf|61010780");

        /**
         * 系统号
         */
        String sysCode="YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "YDLPBUSI_线上线下签到_线上和APP签到.json",
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        sysCode="CLMBUSI";
        dependDataFileNames[0]= "CLMBUSI_PRPDUSER_线上线下_线上签到_状态3.json";
        dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         * 贴源数据比对
         */
        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG","6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");

        Map<String,String> YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO","074fbb|陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_key"),"6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("max_mc_survey_user_sign_log_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("source_table"),"YDLPBUSI_MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tableName"),"MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO");
        Assert.assertEquals(YDLPBUSI_MAX_MC_SURVEY_USER_SIGN_LOG_LICENSE_NO.get("tranid"),"");

        Map<String,String> YDLPBUSI_MC_SURVEY_USER_SIGN_LOG=HbaseOperation.getRowMap("CB_ZJC:YDLPBUSI_MC_SURVEY_USER_SIGN_LOG","e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("create_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("effective"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("fallback"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("index_m_key"),"e71801|1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lat"),"37.554898");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("license_no"),"陕KNB512");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("lng"),"107.61061");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("loaderTime"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("location"),"陕西省榆林市定边县226县道靠近阳光宝贝幼儿园");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_key"),"6ac5e3|8000555466");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_key"),"074fbb|陕KNB512");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_license_no_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("max_mc_survey_user_sign_log_scn"),"A000016096356370000000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_before_key"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("mess_key"),"e71801|1034609|A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("opTs"),"2021-01-03 09:00:37");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("operationType"),"I");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("owner"),"mobileclaim");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("priority_original"),"A00");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("rowid"),"");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn"),"A000016096356375180000000000");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("scn_original"),"1609635637518");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("seqid"),"0");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("sign_status"),"1");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("src_sys"),"YDLPBUSI");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_code"),"8000555466");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_name"),"任建华");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("survey_user_sign_log_id"),"1034609");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tableName"),"MC_SURVEY_USER_SIGN_LOG");
        Assert.assertEquals(YDLPBUSI_MC_SURVEY_USER_SIGN_LOG.get("tranid"),"");

        Map<String,String> CLMBUSI_PRPDUSER=HbaseOperation.getRowMap("CB_ZJC:CLMBUSI_PRPDUSER","6ac5e3|8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("accountcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("address"),"定边县贺圈镇石井子村一组8号");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("age"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assesscompanycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("assessorcertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("authenticrank"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("birthday"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("checkyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("codeflag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("comcode"),"61010780");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("companyyear"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("contractype"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("countrycode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("createdate"),"2020-09-24 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("currentyearintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("defeatlogtimes"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("effective"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("email"),"renjhshx@ccic-net.com.cn");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("evaluationgrade"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertback"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("expertfieldcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("fallback"),"0");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("faxnumber"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("firstlogin"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("flag"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("goodkind"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifynumber"),"612726198907251216");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("identifytype"),"01");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("index_m_key"),"6ac5e3|8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("inserttimeforhis"),"2016-03-29 03:00:25");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("isnationwide"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("jobrank"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loaderTime"),"2020-10-27 09:27:32");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("locktime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("loginsystem"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("makecom"),"61010780");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("marriage"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_before_key"),"6ac5e3|8000555466|A000104369524734680106906481");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mess_key"),"6ac5e3|8000555466|A000104369524734680106906481");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("mobile"),"18019291468");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("nationality"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("newusercode"),"8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldpassword"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("oldusercode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("opTs"),"2020-10-27 09:27:28");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operatetimeforhis"),"2020-10-27 09:27:28");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("operationType"),"U");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("outpositiontime"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("owner"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("partintime"),"2016-03-28 00:00:00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("password"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordexpiredate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("passwordsetdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("phone"),"0912-4433123");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("position"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncertificateno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positioncode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("positionstatus"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postalcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postcode"),"718600");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("postname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority"),"A00");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("priority_original"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("professionalno"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rankname"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("rowid"),"AAAeWoAAaAAOshtAAj");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn"),"A000104369524734680106906481");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("scn_original"),"10436952473468");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seal"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("seqid"),"106906481");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("servicearea"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("sex"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("signstatus"),"3");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tableName"),"PRPDUSER");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlecode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlelevel"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("titlename"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("totalintegral"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("tranid"),"14355318302309031");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usercode"),"8000555466");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("userename"),"Ren Jianhua");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("username"),"任建华");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("usertype"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validdate"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("validstatus"),"1");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("vocationcode"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workphone"),"");
        Assert.assertEquals(CLMBUSI_PRPDUSER.get("workyear"),"");


        /**
         *  APP签到 sign_status=1  和 线上签到 online_sign_status=1
         */
        Map<String,String> CLAIM_DWD_MAX_SURVEY_USER_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("latitude"),"37.554898");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("longitude"),"107.61061");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("mobile"),"18019291468");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status_original"),"3");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("province_code"),"610000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104369524734680106906481_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104369524734680106906481");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_code"),"8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_name"),"任建华");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("target_scn_claim_dwd_max_survey_user_sign_1"),"A000016096356370000000000000|A000104369524734680106906481|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");

        /**
         * APP签到汇总online_num=1,线上签到online2_num=1
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_PPLNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","cc32bf|61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online2_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("province_code"),"610000");
    }

    @Test
    public void test_线上签退(){
/**
 * 系统号
 */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "CLMBUSI_PRPDUSER_线上线下_线上签退.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        /**
         * 签上签退 online_sign_status =0, online_sign_status_original=4
         */
        Map<String,String> CLAIM_DWD_MAX_SURVEY_USER_SIGN=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("latitude"),"37.554898");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("longitude"),"107.61061");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("mobile"),"18019291468");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("online_sign_status_original"),"4");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("operationType"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_clmbusi_prpduser_prpduser"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_clmbusi_prpduser_prpduser"),"U");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("ori_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"I");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("province_code"),"610000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_clmbusi_prpduser_prpduser"),"A000104369613509870109141064_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000_0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_clmbusi_prpduser_prpduser"),"A000104369613509870109141064");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("scn_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"A000016096356370000000000000");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_status"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sign_time"),"2021-01-03 09:00:37");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_clmbusi_prpduser_prpduser"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("sk_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),"6ac5e3|8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("src_sys"),"CLMBUSI");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online2_num"),"0");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online2_num_s1s_name"),"online2_num");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online2_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online_num"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online_num_s1s_name"),"online_num");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("summery_sign_s1s_claim_dws_online_check_pplnum_s1s_cc32bf|61010780_s1s_online_num_s1s_value"),"1");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_code"),"8000555466");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("survey_user_name"),"任建华");
        Assert.assertEquals(CLAIM_DWD_MAX_SURVEY_USER_SIGN.get("target_scn_claim_dwd_max_survey_user_sign_1"),"A000016096356370000000000000|A000104369613509870109141064|!!!!!!!!!!!!!!!!!!!!!!!!!!!!|");

        /**
         * 线上签退 online2_num=0
         */
        Map<String,String> CLAIM_DWS_ONLINE_CHECK_PPLNUM=HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_ONLINE_CHECK_PPLNUM","cc32bf|61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("city_code"),"610800");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode1"),"61000000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode2"),"61010000");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode3"),"61010700");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode4"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode5"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comcode6"),"61010780");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname1"),"陕西");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname2"),"陕西分公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname3"),"榆林中心支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname4"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname5"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("comname6"),"榆林中心支公司定边支公司");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("county_code"),"610825");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online2_num"),"0");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("online_num"),"1");
        Assert.assertEquals(CLAIM_DWS_ONLINE_CHECK_PPLNUM.get("province_code"),"610000");
    }





//    @Test
//    public void test_线上签退_(){
//        Map<String,String> checkMap = new HashMap<>();
//        checkMap.put("CB_ZYY_ZHLP:CLAIM_DWD_MAX_SURVEY_USER_SIGN","000bc0|8000850903");
//
//        checkMap.entrySet().forEach(entry->{
//            String tableName = entry.getKey();
//            String key = entry.getValue();
//            Map<String,String> resultMap = HbaseOperation.getRowMap(tableName,key);
//            String shortName = tableName.split("\\:")[1];
//            System.out.println("Map<String,String> "+shortName+"=HbaseOperation.getRowMap(\""+tableName+"\",\""+key+"\");");
//            resultMap.entrySet().forEach(entry1->{
//                String name = entry1.getKey();
//                String value = entry1.getValue();
//                System.out.println("Assert.assertEquals("+shortName+".get(\""+name+"\"),\""+value+"\");");
//            });
//        });
//    }
}
