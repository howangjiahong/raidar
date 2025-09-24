package com.fulan.dws.handler.service.impl;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import java.util.Date;

/**
 * @Author JiangDexiang
 * @Version  1.0
 * @Date 2020/9/17 17:28
 * @Return String
 * @Description 时间格式处理 ，参数列表： 待处理的时间值，待处理的时间格式，目标格式
 */
public class SimpleDateFormatHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        if(params.length<3 ){
            new BusinessException("DATE-1003",new Object[]{params});
        }
        String reportDate = params[0][0];
        String reportDateFormat = params[1][0];
        String dstDateFormat = params[2][0];

        Date date = DateUtil.StringTodate(reportDate,reportDateFormat);
        reportDate = DateUtil.formatDateToString(date,dstDateFormat);

        return reportDate;
    }

}
