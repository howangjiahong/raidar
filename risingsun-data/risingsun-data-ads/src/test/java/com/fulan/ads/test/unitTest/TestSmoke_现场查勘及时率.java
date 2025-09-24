package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.DateUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_现场查勘及时率
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/10 18:14
 * @VSERSION 1.0
 **/
public class TestSmoke_现场查勘及时率  extends OdsTestBase {
    IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();

    @Test
    public void test_现场查勘及时率(){
        /**
         * 系统号
         */
        String sysCode="OMCC";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "OMCC_app签到异常数据.json"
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
}

    @Test
    public void test_(){
        Long time = DateUtil.cString2Timestamp("2021-03-23 02:03:57.941","").getTime();
        System.out.println(time);


    }
}
