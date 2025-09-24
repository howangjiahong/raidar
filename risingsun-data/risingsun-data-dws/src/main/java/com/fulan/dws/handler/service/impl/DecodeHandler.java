package com.fulan.dws.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME DecodeHandler
 * @DESCRIPTION
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/12 14:17
 * @VSERSION 1.0
 **/
public class DecodeHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
		// 原值
        String str = params[0][0];

        String defaultValue = StringUtils.defaultIfEmpty(params[params.length - 1][0], Constants.SPACE);
        for (int i = 1; i < params.length; i += 2) {
            if (i == params.length - 1){
                break;
            }
            String value = StringUtils.defaultIfEmpty(params[i][0],Constants.SPACE);
            if (str.equals(value)){
                return StringUtils.defaultIfEmpty(params[i + 1][0],Constants.SPACE);
            }
        }
        return defaultValue;
    }
}
