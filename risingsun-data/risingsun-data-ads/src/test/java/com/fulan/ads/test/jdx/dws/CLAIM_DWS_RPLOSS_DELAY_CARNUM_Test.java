package com.fulan.ads.test.jdx.dws;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.util.HbasebytesUtil;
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
public class CLAIM_DWS_RPLOSS_DELAY_CARNUM_Test extends TestBase {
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
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWD_RPLOSS_DELAY_CARINFO","191f5d|bus00000001");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWS_RPLOSS_DELAY_CARNUM","024a9b|1100011");
        HbaseOperation.deleteRow( "CB_ZYY_ZHLP:CLAIM_DWS_RPLOSS_DELAY_CARNUM1",md5+"|"+date+"|1100011");
    }

    /**
     * @Author JiangDexiang
     * @Version  1.0
     * @Date 2020/9/14 15:58
     * @Description 测试入DWS
     */
    @Test
    public void test_dwd_into_dws(){
        String[] testDateFileName ={"JDX_T_EDF_TASK.json","JDX_PRPLCARLOSSAPPROVAL.json"};
//        String[] testDateFileName ={"JDX_PRPLCARLOSSAPPROVAL.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);

        messageProcessService.mainProcess(systemCode,super.prepareConsumerRecordList(testJsonlist),super.prepareBatchOffsetInfo());

        Map<String,String> dws = HbaseOperation.getRowMap(Constants.DWS_PARTION+"CLAIM_DWS_RPLOSS_DELAY_CARNUM","024a9b|1100011");

        Assert.assertTrue(dws.size()>0);

        Assert.assertEquals("1100011",dws.get("comcode"));

        Assert.assertEquals(1, HbasebytesUtil.bytesToLong(dws.get("task_num").getBytes(), 0, false));

        String date = DateUtil.getCurrentDate("yyyy-MM-dd");
        String md5 = Md5Utils.md5(date).substring(0,6);
//        Map<String,String> dws1 = HbaseOperation.getRowMap(Constants.DWS_PARTION+"CLAIM_DWS_RPLOSS_DELAY_CARNUM1",md5+"|"+date+"|1100011");
//
//        Assert.assertTrue(dws1.size()>0);
//
//        Assert.assertEquals("1100011",dws1.get("comcode"));

//        Assert.assertEquals(10000, HbasebytesUtil.bytesToLong(dws1.get("task_num").getBytes(), 0, false));

    }
}
