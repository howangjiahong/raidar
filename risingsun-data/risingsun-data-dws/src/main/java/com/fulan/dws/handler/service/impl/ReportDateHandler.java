package com.fulan.dws.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;

import java.text.SimpleDateFormat;
import java.util.TimeZone;

/**
 * 报案时间处理
 * 报案时间截取到天,并执行日期标准化,标准化后的格式为:YYYY-MM-DD
 * wz
 */
public class ReportDateHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        String reportDate = params[0][0];
        if (reportDate==null||reportDate.length()<10) {
            return Constants.EMPTY_STR;
        }
        reportDate=reportDate.substring(0, 10);
        SimpleDateFormat simpleDateFormat = new SimpleDateFormat(DateUtil.PATTERN_DATE);
        simpleDateFormat.setTimeZone(TimeZone.getTimeZone("GMT+8"));
        try {
             reportDate = simpleDateFormat.format(simpleDateFormat.parse(reportDate));
        } catch (Exception e) {
            return Constants.EMPTY_STR;
        }
        return reportDate;
    }
}
