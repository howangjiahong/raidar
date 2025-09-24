package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;

/**
 * @Author JiangDexiang
 * @Version  1.0
 * @Date 2020/9/16 9:02
 * @Description 字符串拼接 params[0][0] 是指定的分隔符
 */
public class ConcatWsStringHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

		String split = params[0][0] ;
		StringBuilder sb = new StringBuilder();
		for (int i = 1; i < params.length; i++) {
			if(StringUtils.isNotBlank(params[i][0])){
				sb.append(split);
				sb.append(params[i][0]);
			}
		}
		try {
			return sb.substring(1);
		}catch (StringIndexOutOfBoundsException e){
			return Constants.EMPTY_STR;
		}
	}



}
