package com.fulan.ods.handler.service.impl;

import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang.StringUtils;

import java.util.Map;

/**
 * @CLASSNAME TimeToDayHandler
 * @DESCRIPTION 将时间转换为到天的日期
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/26 9:42
 * @VSERSION 1.0
 **/
public class GdTimeToDayHandler implements ISourceSpecialHandler {
    @Override
    public void execute(SourceTableSpecialHandlerConfig config, Map<String, String> columnMap) {
        String gdInsertTime = columnMap.get("gd_insert_time");
        if(StringUtils.isNotEmpty(gdInsertTime)){
            String gdInsertDay = gdInsertTime.substring(0,10);
            columnMap.put("gd_insert_day",gdInsertDay);
        }
    }

    @Override
    public String getHandlerName() {
        return SpecialHandlerTypeEnum.GDTIMETODAY.getSpecialHandlerNameStr();
    }
}
