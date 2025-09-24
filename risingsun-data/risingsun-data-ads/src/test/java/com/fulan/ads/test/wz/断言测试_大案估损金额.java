package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 大案金额测试
 * wz
 */
public class 断言测试_大案估损金额 extends TestBaseWz{
    MessageProcessServiceImpl messageProcessService;
    public 断言测试_大案估损金额(){
        messageProcessService = new MessageProcessServiceImpl();
    }
    public static String systemCode="CLMBUSI";
    public static String physicalTableName="CLAIM_DWD_RP_CLM_CASHSUM";
    public static String dwsTableNmae="CLAIM_DWS_RP_CLM_CASHSUM";
    static {
        System.setProperty("env","local");
    }
    /**
     * 该物理表和汇总表已删除
     */
//    @Test
//    public void 冒烟测试_0015_大案金额_DWD表CLAIM_DWD_RP_LOST_ITEMS正常入库测试(){
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_CLM_CASHSUM","4bbd55|RDFA320200000000381984");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_RP_CLM_CASHSUM","4bbd55|RDFA320200000000381984");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_INFO","4bbd55|RDFA320200000000381984");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","4bbd55|RDFA320200000000381984");
//        /**
//         *1.准备测试数据
//         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
//         */
//        String[] testDateFileName ={"冒烟测试_0002_万下单证滞留案件数_数据PRPLCLAIM正常入ODS库测试.json"};
//        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
//        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
//        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
//        /**
//         *2.开始测试
//         */
//        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
//        List<SavePhysicalRecordVO> savePhysicalRecordVOList = (List<SavePhysicalRecordVO>) messageProcessService.getProcessResultMap().get("physicalList");
//
//        /**
//         * 3.断言测试
//         */
//        /**
//         * 断言找关系的结果 此处只允许生成待测试物理表的1条物理表数据  主键拼写规则断言
//         */
//        List<PersistPhysicalRecord> exceptionPhysicalRecordList = new ArrayList<>();
//        for (SavePhysicalRecordVO savePhysicalRecordVO : savePhysicalRecordVOList) {
//            PersistPhysicalRecord persistPhysicalRecord = savePhysicalRecordVO.getSaveAfterIndbRecord();
//            String tableName = persistPhysicalRecord.getTableName();
//            if (tableName.toUpperCase().equals(physicalTableName)) {
//                exceptionPhysicalRecordList.add(persistPhysicalRecord);
//            }
//        }
//        Assert.assertTrue(exceptionPhysicalRecordList.size()==1);
//        PersistPhysicalRecord exceptPhysicalRecord = exceptionPhysicalRecordList.get(0);
//        String registno = exceptPhysicalRecord.getColumnValue("registno");
//        String  exceptPhysicalRowkey= Md5Utils.md5(registno).substring(0,6)+ Constants.ROWKEY_DEMILITER+registno ;
//        Assert.assertEquals(exceptPhysicalRowkey,exceptPhysicalRecord.getRowkey());
//        /**
//         * 断言dwd层的明细数据是否存在
//         */
//        String exceptPhysicalRecordRowkey = exceptPhysicalRecord.getRowkey();
//        boolean exists = HbaseOperation.isExists(PhysicalTableNameUtil.getPhysicalHBaseTableName(physicalTableName), exceptPhysicalRecordRowkey, 1);
//        Assert.assertTrue(exists);
//        /**
//         * 断言dwd层的技术字段
//         */
//        Map<String, String> columnMapInHbase = HbaseOperation.getRowMap(PhysicalTableNameUtil.getPhysicalHBaseTableName(physicalTableName), exceptPhysicalRecordRowkey);
//        Assert.assertEquals("PRPLCLAIM",columnMapInHbase.get("etl_req_tb"));
//        Assert.assertEquals("A000146313223919970000563170",columnMapInHbase.get("scn_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("A000146313194557360000005629",columnMapInHbase.get("scn_tab_clmbusi_prplregist_prplregist"));
//        //Assert.assertEquals("A000016002275360000001645462",columnMapInHbase.get("scn_tab_clmbusi_max_prplcaseguidancevrify_max_prplcaseguidancevrify"));
//        Assert.assertEquals("A000146313194649820000009479",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
//        Assert.assertEquals("A000146313979301560001330608",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentinfo_prplaccidentinfo"));
//        Assert.assertEquals("A000146313979582560001338510",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
//        Assert.assertEquals("A000146313194557360000005629",columnMapInHbase.get("scn_tab_clmbusi_t_pub_policy_region_cfg_t_pub_policy_region_cfg"));
//        Assert.assertEquals("A000146313225901890000605198",columnMapInHbase.get("scn_tab_clmbusi_prpduser_prpduser"));
//        Assert.assertEquals("A000146313223919970000563170|A000146313223919970000563170|A000146313194557360000005629|A000016002275360000001645462|A000146313194649820000009479|A000146313979301560001330608|A000146313979582560001338510|A000146313194557360000005629|A000146313225901890000605198|",columnMapInHbase.get("target_scn_claim_dwd_rp_clm_cashsum_1"));
//
//        Assert.assertEquals("0b85eb|ADFA202033010000000164",columnMapInHbase.get("sk_tab_clmbusi_prplclaim_prplclaim"));
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_prplregist_prplregist"));
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_max_prplcaseguidancevrify_max_prplcaseguidancevrify"));
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
//        Assert.assertEquals("f47db4|G202008190000000000052",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentinfo_prplaccidentinfo"));
//        Assert.assertEquals("f47db4|G202008190000000000052",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
//        Assert.assertEquals("f97910|1008415",columnMapInHbase.get("sk_tab_clmbusi_t_pub_policy_region_cfg_t_pub_policy_region_cfg"));
//        Assert.assertEquals("fa75e4|6201120015",columnMapInHbase.get("sk_tab_clmbusi_prpduser_prpduser"));
//
//        Assert.assertEquals("CLMBUSI",columnMapInHbase.get("src_sys"));
//        Assert.assertEquals("CLMBUSI",columnMapInHbase.get(Constants.UPD_SYS));
//        Assert.assertEquals("",columnMapInHbase.get(Constants.ETL_JOB));
//        Assert.assertEquals("",columnMapInHbase.get(Constants.ETL_SRC));
//        Assert.assertEquals("",columnMapInHbase.get(Constants.ETL_STAT_CD));
//        Assert.assertEquals("CLMBUSI",columnMapInHbase.get(Constants.UPD_SYS));
//
//        /**
//         * 断言dwd层的业务字段
//         */
//        Assert.assertEquals("1",columnMapInHbase.get("policytype"));
//        Assert.assertEquals("RDFA320200000000381984",columnMapInHbase.get("registno"));
//        Assert.assertEquals("4",columnMapInHbase.get("sumclaim"));
//        Assert.assertEquals("2020-05-28 18:18:59",columnMapInHbase.get("claimdate"));
//        Assert.assertEquals("2020-08-24 15:26:14",columnMapInHbase.get("report_time"));
//        Assert.assertEquals("2020-08-24",columnMapInHbase.get("reportdate"));
//        Assert.assertEquals("15:26:14",columnMapInHbase.get("reporthour"));
//        Assert.assertEquals("1",columnMapInHbase.get("casetp"));
//        Assert.assertEquals("35010000",columnMapInHbase.get("report_comcode"));
//        Assert.assertEquals("2020-09-12",columnMapInHbase.get("damagestartdate"));
//        Assert.assertEquals("15:01:19",columnMapInHbase.get("damagestarthour"));
//        Assert.assertEquals("2020-09-12 15:01:19",columnMapInHbase.get("damage_time"));
//        Assert.assertEquals("6201120015",columnMapInHbase.get("survey_user_code"));
//        Assert.assertEquals("陈伟虹",columnMapInHbase.get("survey_user_name"));
//        Assert.assertEquals("36010111",columnMapInHbase.get("survey_user_comcode"));
//        Assert.assertEquals("2020-09-16 11:38:56",columnMapInHbase.get("submit_time"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode"));
//
//
//        Assert.assertEquals("",columnMapInHbase.get("comname"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode1"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode2"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode3"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode4"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode5"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode6"));
//        Assert.assertEquals("",columnMapInHbase.get("comname1"));
//        Assert.assertEquals("",columnMapInHbase.get("comname2"));
//        Assert.assertEquals("",columnMapInHbase.get("comname3"));
//        Assert.assertEquals("",columnMapInHbase.get("comname4"));
//        Assert.assertEquals("",columnMapInHbase.get("comname5"));
//        Assert.assertEquals("",columnMapInHbase.get("comname6"));
//        /**
//         * 断言dws层数据是否存在
//         */
//        boolean dwsIsExists = HbaseOperation.isExists(PhysicalTableNameUtil.getPhysicalHBaseTableName(dwsTableNmae), exceptPhysicalRecordRowkey,1);
//        Assert.assertTrue(dwsIsExists);
//        /**
//         * 断言dws层数据的具体字段
//         */
//        Map<String, String> dwsColumnMap = HbaseOperation.getRowMap(PhysicalTableNameUtil.getPhysicalHBaseTableName(dwsTableNmae), exceptPhysicalRecordRowkey);
//        /**
//         * 断言dws层的业务字段
//         */
//        Assert.assertEquals("1",dwsColumnMap.get("policytype"));
//        Assert.assertEquals("RDFA320200000000381984",dwsColumnMap.get("registno"));
//        Assert.assertEquals("4",dwsColumnMap.get("sumclaim"));
//        Assert.assertEquals("",dwsColumnMap.get("bom_sumclaim"));
//        Assert.assertEquals("",dwsColumnMap.get("bus_sumclaim"));
//        Assert.assertEquals("2020-05-28",dwsColumnMap.get("claimdate"));
//        Assert.assertEquals("",dwsColumnMap.get("bus_claimdate"));
//        Assert.assertEquals("",dwsColumnMap.get("bom_claimdate"));
//        Assert.assertEquals("2020-08-24 15:26:14",dwsColumnMap.get("report_time"));
//        Assert.assertEquals("2020-08-24",dwsColumnMap.get("reportdate"));
//        Assert.assertEquals("15:26:14",dwsColumnMap.get("reporthour"));
//        Assert.assertEquals("1",dwsColumnMap.get("casetp"));
//        Assert.assertEquals("35010000",dwsColumnMap.get("report_comcode"));
//        Assert.assertEquals("2020-09-12",dwsColumnMap.get("damagestartdate"));
//        Assert.assertEquals("15:01:19",dwsColumnMap.get("damagestarthour"));
//        Assert.assertEquals("2020-09-12 15:01:19",dwsColumnMap.get("damage_time"));
//        Assert.assertEquals("6201120015",dwsColumnMap.get("survey_user_code"));
//        Assert.assertEquals("陈伟虹",dwsColumnMap.get("survey_user_name"));
//        Assert.assertEquals("36010111",dwsColumnMap.get("survey_user_comcode"));
//        Assert.assertEquals("2020-09-16 11:38:56",dwsColumnMap.get("submit_time"));
//        Assert.assertEquals("",dwsColumnMap.get("comcode"));
//        /**
//         * 断言dws层的技术字段
//         */
//        Assert.assertEquals("",dwsColumnMap.get(Constants.ETL_JOB));
//        Assert.assertEquals("",dwsColumnMap.get(Constants.ETL_SRC));
//        Assert.assertEquals("",dwsColumnMap.get(Constants.ETL_STAT_CD));
//        Assert.assertEquals("CLMBUSI",dwsColumnMap.get(Constants.UPD_SYS));
//
//        /**
//         * 断言dws到dwd 案件明细表
//         */
//        Map<String, String> rowMap = HbaseOperation.getRowMap(PhysicalTableNameUtil.getPhysicalHBaseTableName("CLAIM_DWD_RP_INFO"), exceptPhysicalRecordRowkey);
//        Assert.assertEquals("1",rowMap.get("policytype"));
//        Assert.assertEquals("RDFA320200000000381984",rowMap.get("registno"));
//        Assert.assertEquals("",rowMap.get("bom_sumclaim"));
//        Assert.assertEquals("",rowMap.get("bus_sumclaim"));
//        Assert.assertEquals("2020-05-28",rowMap.get("claimdate"));
//        Assert.assertEquals("",rowMap.get("bus_claimdate"));
//        Assert.assertEquals("",rowMap.get("bom_claimdate"));
//        Assert.assertEquals("2020-08-24 15:26:14",rowMap.get("report_time"));
//        Assert.assertEquals("2020-08-24",rowMap.get("reportdate"));
//        Assert.assertEquals("15:26:14",rowMap.get("reporthour"));
//        Assert.assertEquals("1",rowMap.get("casetp"));
//        Assert.assertEquals("35010000",rowMap.get("report_comcode"));
//        Assert.assertEquals("2020-09-12",rowMap.get("damagestartdate"));
//        Assert.assertEquals("15:01:19",rowMap.get("damagestarthour"));
//        Assert.assertEquals("2020-09-12 15:01:19",rowMap.get("damage_time"));
//        Assert.assertEquals("6201120015",rowMap.get("survey_user_code"));
//        Assert.assertEquals("陈伟虹",rowMap.get("survey_user_name"));
//        Assert.assertEquals("36010111",rowMap.get("survey_user_comcode"));
//        Assert.assertEquals("2020-09-16 11:38:56",rowMap.get("submit_time"));
//        Assert.assertEquals("",rowMap.get("comcode"));
//
//        Assert.assertEquals("4",rowMap.get("sumclaim"));
//        Assert.assertTrue(rowMap.get("etl_upd_dttm").compareTo(dwsColumnMap.get("etl_upd_dttm"))>0);
//
//    }

}
