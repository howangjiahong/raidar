package com.fulan.ads.test.jdx.dws;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/14 19:33
 * @Description: 物理表入库测试
 * @Version: 1.0
 */
public class CLAIM_DWS_RPLOSS_DELAY_PPLNUM_Test extends TestBase {
	ISourceRecordStepService iSourceRecordProcessService = new SourceRecordServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    PhysicalProcessServiceImpl physicalProcessService = new PhysicalProcessServiceImpl();
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    public static String systemCode="CLMBUSI";
    static {
        System.setProperty("env","local");
    }

    @Before
    public void delete(){
        String date = DateUtil.getCurrentDate("yyyy-MM-dd");
        String md5 = Md5Utils.md5(date).substring(0,6);
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWS_RPLOSS_DELAY_PPLNUM","024a9b|1100011");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWD_RPLOSS_DELAY_PPLINFO","191f5d|bus00000001");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWS_RPLOSS_DELAY_PPLNUM1",md5+"|"+date+"|1100011");

    }
    /**
     * @Author JiangDexiang
     * @Version  1.0
     * @Date 2020/9/14 15:58
     * @Description 测试入DWD
     */
    @Test
    public void test_dwd_into_dws(){
        // "JDX_PRPLPERSONLOSSAPPROVAL.json","JDX_T_EDF_TASK_V1.json","JDX_PRPLREGIST.json"
        String[] testDateFileName ={"JDX_PRPLPERSONLOSSAPPROVAL.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);

        messageProcessService.mainProcess(systemCode,super.prepareConsumerRecordList(testJsonlist),super.prepareBatchOffsetInfo());

        Map<String,String> dwd = HbaseOperation.getRowMap(Constants.DWS_PARTION+"CLAIM_DWS_RPLOSS_DELAY_PPLNUM","024a9b|1100011");

        Assert.assertTrue(dwd.size()>0);

        Assert.assertEquals("1100011",dwd.get("comcode"));
        Assert.assertEquals("1",dwd.get("task_num"));

        String date = DateUtil.getCurrentDate("yyyy-MM-dd");
        String md5 = Md5Utils.md5(date).substring(0,6);

//        Map<String,String> dwd1 = HbaseOperation.getRowMap(Constants.DWS_PARTION+"CLAIM_DWS_RPLOSS_DELAY_PPLNUM1",md5+"|"+date+"|1100011");
//
//        Assert.assertTrue(dwd1.size()>0);
//
//        Assert.assertEquals("1100011",dwd1.get("comcode"));
//        Assert.assertEquals("10000",dwd1.get("task_num"));
    }
}
