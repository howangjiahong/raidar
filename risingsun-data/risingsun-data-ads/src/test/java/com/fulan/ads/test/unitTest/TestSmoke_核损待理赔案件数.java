package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl_v2;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_核损待理赔案件数
 * @DESCRIPTION 核损待理赔
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/12 13:55
 * @VSERSION 1.0
 **/
public class TestSmoke_核损待理赔案件数 extends OdsTestBase {
	protected MessageProcessServiceImpl_v2 messageProcessService=new MessageProcessServiceImpl_v2();
    IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();

    @Test
    public void test_核损待理赔案件数() {
        /**
         * 系统号
         */
        String sysCode = "CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "CLMBUSI_核损待理赔案件数.json"
        };
        Map<String, String> batchOffsetInfo = createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_INFO","55023d|66666983900");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_UNADJUSTED","55023d|66666983900");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_M","b55a03|44477995555");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_M","7156ad|44477994445");

        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM","b55a03|44477995555");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLCLAIM","7156ad|44477994445");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_2","55023d|66666983900|7156ad|44477994445");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_1","0b5a97|66666983900|44477994445|7156ad|44477994445");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_2","55023d|66666983900|b55a03|44477995555");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:IDX_CLMBUSI_PRPLCLAIM_INDEX_1","7146d6|66666983900|44477995555|b55a03|44477995555");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_UNPENSATE_HIS_ACNUM","827ccb|12345");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList = getOriginalMessage(sysCode, dependDataFileNames);
        List<ConsumerRecord<String, String>> dependConsumerRecordList = createKAFKARecordList(dependOriginalMessageList, batchOffsetInfo);
        messageProcessService.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

        String PRPLREGIST = this.getSourceHBaseTableName(sysCode, "PRPLREGIST");

        Map<String, String> PRPLREGIST_map = iBaseDao.getRowMap(PRPLREGIST, "55023d|66666983900");
        Assert.assertEquals("2020-08-15 11:29:28.849", PRPLREGIST_map.get("allverifytime"));
        Assert.assertEquals("66666983900", PRPLREGIST_map.get("registno"));
        Assert.assertEquals("12345", PRPLREGIST_map.get("comcode"));

        String CLMBUSI_PRPLCLAIM = this.getSourceHBaseTableName(sysCode, "PRPLCLAIM");
        Map<String, String> PRPLCLAIM_map = iBaseDao.getRowMap(CLMBUSI_PRPLCLAIM, "7156ad|44477994445");
        Assert.assertEquals("44477994445", PRPLCLAIM_map.get("claimno"));
        Assert.assertEquals("CI", PRPLCLAIM_map.get("damageflag"));
        Assert.assertEquals("3333.5", PRPLCLAIM_map.get("sumclaim"));
        Assert.assertEquals("", PRPLCLAIM_map.get("endcasedate"));
        Assert.assertEquals("66666983900", PRPLCLAIM_map.get("registno"));

        Map<String, String> PRPLCLAIM1_map = iBaseDao.getRowMap(CLMBUSI_PRPLCLAIM, "b55a03|44477995555");
        Assert.assertEquals("44477995555", PRPLCLAIM1_map.get("claimno"));
        Assert.assertEquals("BI", PRPLCLAIM1_map.get("damageflag"));
        Assert.assertEquals("123.5", PRPLCLAIM1_map.get("sumclaim"));
        Assert.assertEquals("", PRPLCLAIM1_map.get("endcasedate"));
        Assert.assertEquals("66666983900", PRPLCLAIM1_map.get("registno"));

        /**
         * source_index
         *
         */
        /**
         * 物理表比较
         * 'LP_ODS:CLMBUSI_PRPLREGIST','55023d|66666983900'
         * 'LP_ODS:CLMBUSI_PRPLCLAIM','7156ad|44477994445'
         *
         * 'LP_DWD:CLAIM_DWD_APPROVED_CLM_INFO','55023d|66666983900'
         */
        String CLAIM_DWD_APPROVED_UNADJUSTED = this.getPhysicalHBaseTableName("CLAIM_DWD_APPROVED_UNADJUSTED");
        Map<String, String> physicalResult = iBaseDao.getRowMap(CLAIM_DWD_APPROVED_UNADJUSTED, "55023d|66666983900");

        Map<String, String> prplregist = iBaseDao.getRowMap(PRPLREGIST, "55023d|66666983900");
        Map<String, String> prplclaim_ci = iBaseDao.getRowMap(CLMBUSI_PRPLCLAIM, "7156ad|44477994445");
        Map<String, String> prplclaim_bi = iBaseDao.getRowMap(CLMBUSI_PRPLCLAIM, "b55a03|44477995555");

        Assert.assertTrue(StringUtils.isEmpty(prplregist.get("bom_endcasedate")));
        Assert.assertTrue(StringUtils.isEmpty(prplregist.get("bus_endcasedate")));
        Assert.assertTrue(StringUtils.isNotEmpty(prplregist.get("allverifytime")));
        String sumclaim = new BigDecimal(physicalResult.get("bom_claim")).add(new BigDecimal(physicalResult.get("bus_claim"))).multiply(new BigDecimal(10000)).toString();
        String value = new BigDecimal("123.5").add(new BigDecimal("3333.5")).multiply(new BigDecimal("10000")).toString();
        Assert.assertEquals(value, sumclaim);
        String sourceValue = new BigDecimal(prplclaim_ci.get("sumclaim")).add(new BigDecimal(prplclaim_bi.get("sumclaim"))).multiply(new BigDecimal("10000")).toString();
        Assert.assertEquals(sourceValue, sumclaim);


       Map<String,String> resultMap =  HbaseOperation.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_UNPENSATE_HIS_ACNUM","827ccb|12345");
       String regist_num = resultMap.get("regist_num");
       Assert.assertEquals("1", regist_num);
    }

    @Test
    public void test_核损待理赔案件数_生产() {
        /**
         * 系统号
         */
        String sysCode = "CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames = {
                "CLMBUSI_核损待理赔案件数_回退.json"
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
