package com.fulan.dws.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang3.StringUtils;
import java.util.Calendar;
import java.util.Date;


/**
 * YYYY-MM-DD HH  hour级别时间格式化
 * 支持传入一个 yyyy-MM-DD HH:mm:ss SSS 参数
 * 或者 yyyy-MM-DD 00:00:00 000和 HH:mm:ss SSS
 * 统一格式化成YYYY-MM-DD HH (1-24小时)
 */
public class CalculationHourLevelHandler extends AbstractDwsSpecialHandler {

    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        String report_date = "";
        String report_hour = "";
        String report_Time = "";

        if (params.length == 1) {
            report_Time = params[0][0];
            if (StringUtils.isEmpty(report_Time)) {
                return Constants.EMPTY_STR;
            }
        }
        if (params.length == 2) {
            report_date = params[0][0];
            report_hour = params[1][0];
            if (StringUtils.isEmpty(report_date)
                    || StringUtils.isEmpty(report_hour)
                    || report_date.length() < 10) {
                return Constants.EMPTY_STR;
            }
            report_date = report_date.substring(0, 10);
            report_Time = report_date + Constants.KONG_GE + report_hour;
        }
        Date acc_date = DateUtil.dateUnified(report_Time);
        Calendar cal = Calendar.getInstance();
        cal.setTime(acc_date);
//        cal.add(Calendar.HOUR, 1);// 24小时制
        acc_date = cal.getTime();

        String result_date = DateUtil.formatDateToString(acc_date, DateUtil.YYYY_MM_DD_HH_FORMAT);
        return result_date;
    }


}
