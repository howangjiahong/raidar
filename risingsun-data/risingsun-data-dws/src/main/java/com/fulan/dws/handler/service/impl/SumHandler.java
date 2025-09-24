package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang3.StringUtils;
import java.math.BigDecimal;

/**
 * @CLASSNAME SumHandler
 * @DESCRIPTION 将指定数据的进行累加
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/9 19:41
 * @VSERSION 1.0
 **/
public class SumHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        BigDecimal result =  new BigDecimal("0");
        for (int i = 0; i < params.length; i++) {
            String sumStr = StringUtils.defaultIfEmpty(params[i][0], "0");
            result = new BigDecimal(sumStr).add(result);
        }
        return result.toString();
    }
}
