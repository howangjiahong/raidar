package com.fulan.dws.handler.service;

import com.fulan.core.base.util.SplitTypt;
import com.fulan.dwd.handler.service.SpecialHandler;
import com.fulan.dwd.parameter.service.ParameterService;
import com.fulan.dwd.parameter.service.impl.ParameterServiceImpl;

import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @Author Yunxuan.Fan
 * @Description //物理表数据字段生成特别计算
 * @Date 15:11 2020/8/30
 * @Param
 * @return
 **/
public abstract class DwsSpecialHandlerFactory {
    private static final Logger log = LoggerFactory.getLogger(DwsSpecialHandlerFactory.class);
    private static ParameterService parameterService = new ParameterServiceImpl();
    /*
    装载specialHandler key-->handlr名字 value-->SpecialHandler类
     */
    private static ConcurrentHashMap<String, DwsSpecialHandler> specialHandlerMap = new ConcurrentHashMap<>();

    /*
     * 静态代码块 实现specialHandler装载到 specialHandlerMap
     */
    static {
        String packageName = DwsSpecialHandlerFactory.class.getPackage().getName();
        try {
            PathMatchingResourcePatternResolver r = new PathMatchingResourcePatternResolver();
            Resource[] resources = r.getResources("classpath*:/com/fulan/dws/handler/service/impl/*.class");
            for (Resource resource : resources) {
                if (resource.getFilename().endsWith(".class")) {
                    String fileName = resource.getFilename();
                    String classSimpleName = fileName.substring(0, fileName.indexOf(SplitTypt.SPOT));
                    Class clazz = Class.forName(packageName + SplitTypt.SPOT + "impl" + SplitTypt.SPOT + classSimpleName);
                    specialHandlerMap.put(clazz.getSimpleName(), (DwsSpecialHandler)clazz.newInstance());
                }
            }
        } catch (IOException e) {
            log.error("特殊字段处理对象获取错误!");
        } catch (IllegalAccessException e) {
            log.error("特殊字段处理对象获取错误!");
        } catch (InstantiationException e) {
            log.error("特殊字段处理对象获取错误!");
        } catch (ClassNotFoundException e) {
            log.error("特殊字段处理对象获取错误!");
        }
        log.debug("创建特殊处理对象完毕!数量:" + specialHandlerMap.size());
    }

    /**
     * 通过specialHandler的名字获取相应的类
     * @param specialHandName specialHandler的名字
     * @return specialHandler类
     * wz
     */
    public static DwsSpecialHandler getSpecialHandler(String specialHandName) {
        DwsSpecialHandler specialHandle = null;
        try {
            if (StringUtils.isNotEmpty(specialHandName)) {
                specialHandle = specialHandlerMap.get(specialHandName);
            }
        } catch (Exception e) {
        	log.error(e.getMessage(), e);
        }
        return specialHandle;
    }

    /**
     * 通过某个specialHandler的class加载所有的handler.class
     * @param clazz class
     * @return
     * wz
     */
    @SuppressWarnings("rawtypes")
    private static Set<Class> getAllInterface(Class clazz) {
        Set<Class> result = new HashSet<>();
        Class[] interClasses = clazz.getInterfaces();
        if (interClasses.length > 0)
            result.addAll(Arrays.asList(interClasses));
        Class superClass = clazz.getSuperclass();
        if (superClass != null) {
            result.addAll(getAllInterface(superClass));
        }
        return result;
    }
    public static void main(String[] args){
    	for(String key : specialHandlerMap.keySet()) {
    		DwsSpecialHandler handler=specialHandlerMap.get(key);
    		System.out.println("key = " + key+"---"+handler.getHandlerName());
    	}
    	 
    }
}
