package com.fulan.dws.handler.service.impl;

import com.fulan.dws.handler.service.AbstractDwsSpecialHandler;
import com.fulan.dws.model.SummaryRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @CLASSNAME CheckClaimApprovalHandle
 * @DESCRIPTION 通过险种类型判定具备几个险种,然后获取最大核赔通过时间
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/9 16:49
 * @VSERSION 1.0
 **/
public class GetLastUnderWriteEndDateHandler extends AbstractDwsSpecialHandler {
    @Override
    public String executeHandlerMethod(SummaryRecord summaryRecord, String[]... params) {
        String type = params[0][0];
        String underwriteenddate_CI = StringUtils.defaultString(params[1][0], "");
        String underwriteenddate_BI = StringUtils.defaultString(params[2][0], "");

        switch (type) {
            case "0":
            	if(StringUtils.isNotEmpty(underwriteenddate_CI)){
            		return substringDate(underwriteenddate_CI,0,10);
            	}
                break;
            case "1":
            	if(StringUtils.isNotEmpty(underwriteenddate_BI)){
            		return substringDate(underwriteenddate_BI,0,10);
            	}
                break;
            case "2":
            	if(StringUtils.isNotEmpty(underwriteenddate_CI) && StringUtils.isNotEmpty(underwriteenddate_BI)){
            		String ci=substringDate(underwriteenddate_CI,0,10);
            		String bi=substringDate(underwriteenddate_BI,0,10);
            		if(ci.compareTo(bi)>0){
            			return ci;
            		}
            		return bi;
            	}
                break;
            default:
                break;
        }
        return "0";
    }

    private String substringDate(String date, int begin, int end) {
        return date.substring(begin, end);
    }

}
