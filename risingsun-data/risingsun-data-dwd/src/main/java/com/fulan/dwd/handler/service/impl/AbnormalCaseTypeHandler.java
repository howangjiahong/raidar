package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME AbnormalCaseTypeHandler
 * @DESCRIPTION 异常案件类型
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/19 11:24
 * @VSERSION 1.0
 **/
public class AbnormalCaseTypeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String  canceldate = params[0][0];
        String  isonlinecase = params[1][0];
        if(StringUtils.isNotEmpty(canceldate)){
            return "0";
        }
        if(StringUtils.isEmpty(canceldate) && "1".equals(isonlinecase)){
            return "1";
        }
        if(StringUtils.isEmpty(canceldate) && !"1".equals(isonlinecase)){
            return "2";
        }
        return "2";
    }
}
