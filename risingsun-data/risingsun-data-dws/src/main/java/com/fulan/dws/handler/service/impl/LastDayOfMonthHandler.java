package com.fulan.dws.handler.service.impl;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang.StringUtils;

import java.util.Date;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/18 10:07
 * @Description: 获取当月最后一天日期并格式化
 * @Version: 1.0
 */
public class LastDayOfMonthHandler extends AbstractDwsSpecialHandler {

    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        try {
            if (params.length < 3) {
                new BusinessException("DATE-1003", new Object[]{params});
            }
            String reportDate = params[0][0];
            String reportDateFormat = params[1][0];
            String dstDateFormat = params[2][0];

            if (StringUtils.isEmpty(reportDate)
                    || StringUtils.isEmpty(reportDateFormat)
                    || StringUtils.isEmpty(dstDateFormat)) {
                return "0";
            }

            Date date = DateUtil.StringTodate(reportDate, reportDateFormat);
            if (null == date) {
                return "0";
            }
            Date lastDate = DateUtil.getLastDayOfMonth(date);
            reportDate = DateUtil.formatDateToString(lastDate, dstDateFormat);
            return reportDate;
        } catch (Exception e) {
            return "0";
        }
    }

}
