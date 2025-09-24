package com.fulan.dwd.handler.service.impl;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 比较多个个字符串 取最大
 * wz
 */
public class CompareHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
		String maxString="";
		for (int i = 0; i < params.length-1; i++) {
			String s1 = StringUtils.defaultIfEmpty(params[i][0], Constants.SPACE);
			String s2 = StringUtils.defaultIfEmpty(params[i+1][0], Constants.SPACE);
			if (s1.compareTo(s2)>=0) {
				maxString=s1;
			}else {
				maxString=s2;
			}
		}
		return maxString;
	}

	public static void main(String[] args) {
		String[][] params=new String[7][1];
		params[1][0]="1990-1-1";
		params[2][0]="1990-5-1";
		params[3][0]="1990-2-1";
		params[4][0]="1990-3-1";
		params[5][0]="1990-6-1";
		params[6][0]="1990-7-1";
		params[0][0]="1990-4-1";


		String maxString="";
		for (int i = 0; i < params.length-1; i++) {
			String s1 = params[i][0];
			String s2 = params[i+1][0];
			if (s1.compareTo(s2)>=0) {
				maxString=s1;
			}else {
				maxString=s2;
			}
		}
		PrintLogUtil.printLog(maxString);
	}
}
