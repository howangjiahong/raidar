package com.fulan.data.batch.service;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 13:36
 * @Description: 批量脚本执行工厂类
 * @Version: 1.0
 */
public class ServiceFactory {

    private static final String path = ServiceFactory.class.getPackage().getName()+".impl.";

    public static AbstractService getActualService(String serviceName) throws ClassNotFoundException, IllegalAccessException, InstantiationException {

        AbstractService service = (AbstractService)Class.forName(path+serviceName).newInstance();

        return service;
    }
}
