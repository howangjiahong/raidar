package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * 报案时间处理
 * 报案时间 = 报案天截取10位 + 报案小时
 * wz
 */
public class ReportDataHourHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        if (params==null||params.length!=2) {
            return Constants.EMPTY_STR;
        }
        String reportDay = params[0][0];
        String reportHour = params[1][0];
        if (reportDay==null||reportDay.length()<10) {
            return Constants.EMPTY_STR;
        }
        reportDay=reportDay.substring(0,10);
        String reportTime = reportDay+Constants.KONG_GE+reportHour;
        return reportTime;
    }
}
