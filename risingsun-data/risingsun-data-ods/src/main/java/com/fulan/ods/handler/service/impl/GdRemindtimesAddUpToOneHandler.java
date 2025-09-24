package com.fulan.ods.handler.service.impl;

import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang3.StringUtils;
import java.math.BigDecimal;
import java.util.Map;

/**
 * @CLASSNAME RemindtimesAddUpToOneHandler
 * @DESCRIPTION 催办次数+1
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/8 9:11
 * @VSERSION 1.0
 **/
public class GdRemindtimesAddUpToOneHandler implements ISourceSpecialHandler {
    @Override
    public void execute(SourceTableSpecialHandlerConfig config, Map<String, String> columnMap) {
        String remindtimes = columnMap.get("remindtimes");
        if(StringUtils.isNotEmpty(remindtimes)){
            remindtimes = new BigDecimal(remindtimes).add(new BigDecimal("1")).toString();
            columnMap.put("remindtimes",remindtimes);
        }
    }

    @Override
    public String getHandlerName() {
        return SpecialHandlerTypeEnum.GDRemindtimesAddUpToOne.getSpecialHandlerNameStr();
    }
}
