package com.fulan.ods.handler.service.impl;

import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import org.apache.commons.lang.StringUtils;
import java.util.Map;

/**
 * @CLASSNAME DistrictCodeIsNullHandler
 * @DESCRIPTION CC线上签到数据的区域为空的话，赋默认值
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/22 11:15
 * @VSERSION 1.0
 **/
public class DistrictCodeIsNullHandler  implements ISourceSpecialHandler {
    @Override
    public void execute(SourceTableSpecialHandlerConfig config, Map<String, String> columnMap) {
        String districtCode = columnMap.get("district_code");
        if(StringUtils.isEmpty(districtCode) || StringUtils.isEmpty(districtCode.trim())){
            columnMap.put("district_code","00000000");
        }
    }

    @Override
    public String getHandlerName() {
        return SpecialHandlerTypeEnum.DistrictCodeIsNull.getSpecialHandlerNameStr();
    }
}
