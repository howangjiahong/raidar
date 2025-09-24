package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_在线查勘员信息
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/22 9:37
 * @VSERSION 1.0
 **/
public class TestSmoke_在线查勘员信息 extends OdsTestBase {


	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
    IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();

    @Test
    public void test_APP签到() {
        /**
         * 系统号
         */
        String sysCode = "YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "YDLPBUSI_在线查勘员信息.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);
    }
}
