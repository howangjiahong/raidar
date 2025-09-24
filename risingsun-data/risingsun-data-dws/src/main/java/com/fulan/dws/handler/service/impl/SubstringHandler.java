package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME SubstringHandler
 * @DESCRIPTION 字段指定长度截取
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/11 20:54
 * @VSERSION 1.0
 **/
public class SubstringHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
       String value = params[0][0];
       try{
           int begin = Integer.parseInt(params[1][0]);
           int end = Integer.parseInt(params[2][0]);
           value = value.substring(begin,end);
       }catch(Exception e){

       }
       return value;
    }
}
