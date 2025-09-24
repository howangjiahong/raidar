package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @CLASSNAME CheckEndcasedateIsNullHandler
 * @DESCRIPTION 判定是否核损待理赔
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/5 16:52
 * @VSERSION 1.0
 **/
public class CheckEndcasedateIsNullHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {

        String endcasedate_ci = StringUtils.defaultString(params[0][0], "");
        String endcasedate_bi = StringUtils.defaultString(params[1][0], "");

        if(StringUtils.isEmpty(endcasedate_ci) || StringUtils.isEmpty(endcasedate_bi)){
            return "1";
        }
        return "0";
    }
}
