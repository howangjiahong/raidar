package com.fulan.ads.test.unitTest;

import com.fulan.dws.handler.service.impl.CalculationHourLevelHandler;
import com.fulan.ods.unitTest.OdsTestBase;
import org.junit.Assert;
import org.junit.Test;

/**
 * @CLASSNAME TestSmoke_CalculationHourLevelHandler
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/12/10 11:27
 * @VSERSION 1.0
 **/
public class TestSmoke_CalculationHourLevelHandler  extends OdsTestBase {

    CalculationHourLevelHandler calculationHourLevelHandler = new CalculationHourLevelHandler();

    @Test
    public void test_日期格式转换1(){
        String[][] params = new String[2][1];
        params[0][0]="2020-12-10 00:00:00.000";
        params[1][0]="11:31:00.000";
        String result = calculationHourLevelHandler.executeHandlerMethod(null,params);
        Assert.assertEquals("2020-12-10 11",result);
    }
    @Test
    public void test_日期格式转换2(){
        String[][] params = new String[1][1];
        params[0][0]="2020-12-10 11:31:00";
        String result = calculationHourLevelHandler.executeHandlerMethod(null,params);
        Assert.assertEquals("2020-12-10 11",result);
    }
}
