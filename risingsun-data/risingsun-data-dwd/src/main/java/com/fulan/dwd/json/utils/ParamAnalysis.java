package com.fulan.dwd.json.utils;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.json.model.Condition;
import com.fulan.dwd.json.model.Parameter;
import com.fulan.dwd.json.model.SpecialHandleConfig;
import com.fulan.ods.enumeration.ParamTypeEnum;

/**
 * json解析
 * 如果传过来的是param对象，返回的类型为JSON需根据自己的需要转换为自己需要的实体类(理解Handel、Condition)
 * @author Kim
 *
 */
public class ParamAnalysis {

	private static Parameter analysis(Object json) {
		Parameter paramResult = new Parameter();
		Object value = null;
		if (json instanceof String) {
			String str = (String) json;
			//${t1.name}
			if (str.startsWith("${") && str.endsWith("}")) {
				paramResult.setType(ParamTypeEnum.VARIABLE);
				value = str.substring(str.indexOf("${") + 2, str.indexOf("}"));
			//系统常量
			} else if ((str.startsWith("$${") && str.endsWith("}"))) {
				paramResult.setType(ParamTypeEnum.SYS_CONSTANT);
				value = str.substring(str.indexOf("$${") + 3, str.indexOf("}"));
			//1,2,3
			}  else if(str.startsWith("{") && str.endsWith("}")){
				//表名parameter为一个json，不过类型定义为string了
				paramResult.setType(ParamTypeEnum.JSON);
				value = json;
			} else if(str.startsWith("[") && str.endsWith("]")){
				JSONArray array = JSONArray.parseArray(str);
				paramResult.setType(ParamTypeEnum.ARR_VARIABLE);
				Parameter [] result = new Parameter[array.size()];
				for(int i=0;i<array.size();i++){
					result[i] = paramAnalysis(array.get(i));
				}
				value = result;
			}else if(json instanceof JSONArray){
				JSONArray array = (JSONArray)json;
				paramResult.setType(ParamTypeEnum.ARR_VARIABLE);
				Parameter [] result = new Parameter[array.size()];
				for(int i=0;i<array.size();i++){
					result[i] = paramAnalysis(array.get(i));
				}
				value = result;
			}else if (str.indexOf(",") != -1) {
				paramResult.setType(ParamTypeEnum.ARR);
				value = str.split(",");
			//1
			} 
			else {
				paramResult.setType(ParamTypeEnum.CONSTANT);
				value = str;
			}
		//对象类型
		} else if (json instanceof JSONObject) {
			paramResult.setType(ParamTypeEnum.JSON);
			value = json;
		} else if(json instanceof JSONArray){
			JSONArray array = (JSONArray)json;
			paramResult.setType(ParamTypeEnum.ARR_VARIABLE);
			Parameter [] result = new Parameter[array.size()];
			for(int i=0;i<array.size();i++){
				result[i] = paramAnalysis(array.get(i));
			}
			value = result;
		}
		
		paramResult.setValue(value);
		return paramResult;
	}
	
	/**
	 * 解析参数对象
	 * 
	 * @param param
	 * @return
	 */
	public static Parameter paramAnalysis(Object param) {
		
		Parameter analysis = analysis(param);
		if (analysis.getType() == ParamTypeEnum.JSON) {
			analysis.setType(ParamTypeEnum.HANDLE);
			analysis.setValue(JSON.parseObject(param.toString(), SpecialHandleConfig.class));
		}
		return analysis;
	}
	
	/**
	 * 解析条件对象
	 * @param condition
	 * @return
	 */
	public static Parameter conditionAnalysis(String condition) {
		Parameter analysis = analysis(condition);
		if (analysis.getType() == ParamTypeEnum.JSON) {
			analysis.setType(ParamTypeEnum.CONDITION);
			analysis.setValue(JSON.parseObject(condition, Condition.class));
		}
		return analysis;
	}
	
	public static void main(String[] args) {
		String [] tests = "abc.".split("\\.");
		PrintLogUtil.println(tests.length);
	}
	
}
