package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @CLASSNAME CompareCountHandler
 * @DESCRIPTION 参数按照条件进行计数并返回
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/14 19:32
 * @VSERSION 1.0
 **/
public class CompareCountHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        int result = 0;
        String compareValue = StringUtils.defaultString(params[0][0],"");
        for (int i = 1; i < params.length; i++) {
            if(compareValue.equals(params[i][0])){
                result ++;
            }
        }
        return Integer.toString(result);
    }
}
