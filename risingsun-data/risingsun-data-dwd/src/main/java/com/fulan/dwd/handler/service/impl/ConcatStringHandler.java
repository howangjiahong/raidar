package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * @Author JiangDexiang
 * @Version  1.0
 * @Date 2020/9/16 9:02
 * @Description 字符串拼接 ,不指定分隔符
 */
public class ConcatStringHandler extends AbstractSpecialHandler {

	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

		StringBuilder sb = new StringBuilder("");
		for (int i = 0; i < params.length; i++) {
			if(StringUtil.isEmpty(params[i][0])){
				sb.append("");
			}
			else{
				sb.append(params[i][0]);
			}
			
		}
		return sb.toString();

	}
}
