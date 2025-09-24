package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME IsSurveyDayHandler
 * @DESCRIPTION 现场查勘案件类型判定
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/10 14:54
 * @VSERSION 1.0
 **/
public class IsSurveyDayHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String isonlinecase = params[0][0];
        String canceldate = params[1][0];
        String scene_type = params[2][0];
        String sceneregistfalg = params[3][0];
        if("1".equals(sceneregistfalg)
                && "2".equals(scene_type)
                && !"1".equals(isonlinecase)
                && StringUtils.isEmpty(canceldate)){
            return "1";
        }
        return "0";
    }
}
