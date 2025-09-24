package com.fulan.dwd.json.filter.service;


import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.SplitTypt;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.enumeration.ExpressionTypeEnum;
import com.fulan.ods.source.config.model.Expression;
import org.apache.commons.lang.StringUtils;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class ExpressionHandlerFactory {
	private static Map<String,ExpressionHandler> handleMap = new HashMap<String,ExpressionHandler>();
	/**
	 * 获取ExpressionHandler
	 * handler的名称请遵循如下格式 ExpressionTypeEnum_DataTypeEnum ,如对于String 的 =操作那么handName为 EQ_String
	 * @param entity
	 * @return
	 */
	public static ExpressionHandler getExpressionHandler(Expression entity)
	{
		ExpressionHandler handle = null;
		try
		{
			if(entity==null){
				throw new Exception("ExpressionHandler--Expression is null--No matching handle was found.");
			}
			ExpressionTypeEnum expressionType=entity.getExpressionType();
			DataTypeEnum dataType=entity.getDataType();
			if(expressionType==null){
				throw new Exception("ExpressionHandler--ExpressionTypeEnum is null--No matching handle was found.");
			}
			if(dataType==null){
				dataType=DataTypeEnum.STRING;
			}
			String handName=expressionType.toString()+"_"+dataType.getDataType();//.dataType.toString();
			handle=getExpressionHandler(handName);
		}
		catch(Exception ex){
			PrintLogUtil.println(ex.getMessage());
			//ex.printStackTrace();
		}
		return handle;
	}
	public static ExpressionHandler getExpressionHandler(String handName) 
	{
		ExpressionHandler handle = null;

		try {
			if(StringUtils.isNotEmpty(handName)){
				handle = handleMap.get(handName.toLowerCase());
			}
			else{
				return null;
			}
			if (handle==null) {	
				PathMatchingResourcePatternResolver r= new PathMatchingResourcePatternResolver();
				Resource [] resources = r.getResources("classpath*:com/fulan/dwd/expression/handler/impl/*.class");
				for(Resource resource:resources){
					if(resource.getFilename().endsWith(".class")){
						String fileName = resource.getFilename();
						String classSimpleName = fileName.substring(0,fileName.indexOf(SplitTypt.SPOT));

						@SuppressWarnings("rawtypes")
						Class clazz = Class.forName("com.fulan.dwd.expression.handler.impl." + classSimpleName);
						@SuppressWarnings("rawtypes")
						Set<Class> interfaces = getAllInterface(clazz);
						
						if(interfaces.contains(ExpressionHandler.class)){
							ExpressionHandler sh = (ExpressionHandler)clazz.newInstance();
							if(handName.equalsIgnoreCase(sh.getHandlerName())){
								handleMap.put(sh.getHandlerName().toLowerCase(), sh);
							}
						}
					}				
				}
				
			}
			
			if(StringUtils.isNotEmpty(handName)){
				handle = handleMap.get(handName.toLowerCase());
			}
			return handle;

		} catch (SecurityException e) {
			//log.error("特殊字段处理对象获取错误!");
		} catch (IllegalArgumentException e) {
			//log.error("特殊字段处理对象获取错误!");
		} catch(Exception e){
			//e.printStackTrace();
		}finally {
		}
		
		return null;
		 
	}
	
	@SuppressWarnings("rawtypes")
	private static Set<Class> getAllInterface(Class clazz){
		Set<Class> result = new HashSet<Class>();
		Class [] interClasses = clazz.getInterfaces();
		if(interClasses.length >0) {
			result.addAll(Arrays.asList(interClasses));
		}
		Class superClass = clazz.getSuperclass();
		if(superClass != null){
			result.addAll(getAllInterface(superClass));
		}
		return result;
	}

	public static void main(String[] args){
		//PrintLogUtil.println(getAllInterface(AgmtIdHandler.class));
		//PrintLogUtil.println(SpecialHandlerFactory.getSpecialHandler("agmtId"));
		PrintLogUtil.println(ExpressionTypeEnum.EQ.toString());
	}
}
