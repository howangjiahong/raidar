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
 * @Description 取当前系统时间并格式化处理 ，参数列表： 目标格式
 */
public class NowDateFormatHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {

        String dstDateFormat = params[0][0];

        String reportDate = DateUtil.getCurrentDate(dstDateFormat);

        return reportDate;
    }

}
