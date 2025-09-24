package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 查勘率 分母 线下案件
 */

public class OffLineCaseHander extends AbstractSpecialHandler {


    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String sceneregistfalg = params[0][0];
        String canceldate = params[1][0];
        String isonlinecase = params[2][0];

        if ("1".equals(sceneregistfalg)&& StringUtils.isEmpty(canceldate)&& (!"1".equals(isonlinecase))) {
            return "1";
        } else {
            return "0";
        }

    }

    public static void main(String[] args) {
        PhysicalRecord physicalRecord = new PhysicalRecord();
        OffLineCaseHander ss = new OffLineCaseHander();
        String[][] params = {{"001"}, {"1"}, {"0"}};
        String result = ss.executeHandlerMethod(physicalRecord, params);
/*
        System.out.println(result);
*/
        PrintLogUtil.printLog(result);

    }
}
