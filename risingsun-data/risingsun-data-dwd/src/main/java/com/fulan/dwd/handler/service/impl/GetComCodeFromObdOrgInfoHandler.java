package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import org.apache.commons.lang.StringUtils;
import java.util.Map;

/**
 * @CLASSNAME getDataFromObdOrgInfoHandler
 * @DESCRIPTION 从 obd_org_info 获取查勘车的基本信息
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 10:44
 * @VSERSION 1.0
 **/
public class GetComCodeFromObdOrgInfoHandler extends AbstractSpecialHandler {
    IBaseDao baseDao = new BaseHBaseDaoImpl();
    private String OBD_ORG_INFO_TABLENAME = Constants.SOURCE_PARTION + "OBD_OBD_ORG_INFO";
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String plateno = params[0][0];
        if(StringUtils.isEmpty(plateno)){
            return "";
        }
        String rowKey = plateno;
        Map<String,String> resultMap = baseDao.getRowMapByRowkey(OBD_ORG_INFO_TABLENAME,rowKey);
        String result = StringUtils.defaultIfEmpty(resultMap.get("comcode3"),"");
        return result;
    }
}
