package com.fulan.ods.handler.service;


import com.fulan.core.base.util.SplitTypt;

import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.io.IOException;
import java.util.*;

// TODO: 2020/8/24 该类需测试 尤其handler类名封装 wz
public class SourceSpecialHandlerFactory {
	private static final Logger log = LoggerFactory.getLogger(SourceSpecialHandlerFactory.class);

	private static Map<String, ISourceSpecialHandler> specialHandleMap = new HashMap<>();
	
	static{
		try {
			String packageName = SourceSpecialHandlerFactory.class.getPackage().getName();
			PathMatchingResourcePatternResolver r= new PathMatchingResourcePatternResolver();
			Resource[] resources = r.getResources("classpath*:/com/fulan/ods/handler/service/impl/*.class");
			for(Resource resource:resources){
				if(resource.getFilename().endsWith(".class")){
					String fileName = resource.getFilename();
					String classSimpleName = fileName.substring(0,fileName.indexOf(SplitTypt.SPOT));
					
					@SuppressWarnings("rawtypes")
//					Class clazz = Class.forName(packageName +  SplitTypt.SPOT + "impl"+ SplitTypt.SPOT + classSimpleName);

                    Class clazz = Class.forName(packageName +  SplitTypt.SPOT + "impl"+ SplitTypt.SPOT + classSimpleName);
					
					@SuppressWarnings("rawtypes")
					Set<Class> interfaces = getAllInterface(clazz);
					
					if(interfaces.contains(ISourceSpecialHandler.class)){
						ISourceSpecialHandler sh = (ISourceSpecialHandler)clazz.newInstance();
						specialHandleMap.put(sh.getHandlerName(), sh);
					}


				}				
			}
			log.debug("创建特殊处理对象完毕!数量:" + specialHandleMap.size());
		} catch (IOException e) {
			log.error("特殊字段处理对象获取错误!");
		} catch (ClassNotFoundException e) {
			log.error("特殊字段处理对象获取错误!");
		} catch (InstantiationException e) {
			log.error("特殊字段处理对象获取错误!");
		} catch (IllegalAccessException e) {
			log.error("特殊字段处理对象获取错误!");
		}
		
	}
	
	public static ISourceSpecialHandler getSpecialHandler(String specialHandName) {
			
		if(StringUtils.isNotEmpty(specialHandName)){
			return specialHandleMap.get(specialHandName);
		}
		return null;
	}
	
	@SuppressWarnings("rawtypes")
	private static Set<Class> getAllInterface(Class clazz){
		Set<Class> result = new HashSet<Class>();
		Class [] interClasses = clazz.getInterfaces();
		if(interClasses.length >0)
			result.addAll(Arrays.asList(interClasses));
		Class superClass = clazz.getSuperclass();
		if(superClass != null){
			result.addAll(getAllInterface(superClass));
		}
		return result;
	}

	public static void main(String[] args){
		for(String key : specialHandleMap.keySet()) {
			ISourceSpecialHandler iSourceSpecialHandler = specialHandleMap.get(key);
			System.out.println("key = " + key+"---"+iSourceSpecialHandler.getHandlerName());
		}

	}
}
