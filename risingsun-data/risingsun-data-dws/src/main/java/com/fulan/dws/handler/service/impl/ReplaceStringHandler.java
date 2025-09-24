package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;

/**
 * @CLASSNAME SubstringHandler
 * @DESCRIPTION 字符串替换
 * @AUTHOR jiangdexiang
 * @DATE 2020/9/11 20:54
 * @VSERSION 1.0
 **/
public class ReplaceStringHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
       String value = params[0][0];
       try{

           return value.replaceAll(params[1][0],params[2][0]);
       }catch(Exception e){
           return value;
       }

    }
}
