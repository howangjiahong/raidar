package com.fulan.hbase.constants;

import java.util.ArrayList;
import java.util.List;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;

public final class HbaseEnvConstant {

    //相应环境配置文件地址
    public static final String ENV_PROFILE_KEY = "spring.config.location";
    //注册中心one、two、three等标识
    public static final String ACTIVE_KEY = "spring.profiles.active";
    //HBase使用的环境变量key
    public static final String ENV_KEY = "env";
    //服务类型标识
    public static final String SERVER_TYPE_KEY = "server.TYPE";
    //各个环境
    public static final String LOCAL = "local";

    public static final String DEV = "dev";

    public static final String PRO = "pro";

    private static List<String> getDevEnv() {
        List<String> list = new ArrayList<String>();
        list.add(Constants.ENVLOCALNAME);
        list.add(Constants.ENVDEVNAME);
        return list;
    }

    private static List<String> getProEnv() {
        List<String> list = new ArrayList<String>();
        list.add(Constants.ENVPRONAME);
        return list;
    }

    /**
     * 判断是否为开发环境
     *
     * @param env
     * @return true是开发环境 false非开发环境
     */
    private static boolean isDevEnv(String env) {
        List<String> list = getDevEnv();
        if (list.contains(env)) {
            return true;
        }
        return false;
    }

    /**
     * 判断是否生产环境
     *
     * @param env
     * @return true是生产环境，false非生产环境
     */
    public static boolean isProEnv(String env) {
        List<String> list = getProEnv();
        if (list.contains(env)) {
            return true;
        }
        return false;
    }

    /**
     * 判断环境是否合法有效
     *
     * @param env
     * @return
     */
    public static boolean checkEvn(String env) {
        if (!(StringHelper.equals(env, Constants.ENVLOCALNAME)
                || StringHelper.equals(env, Constants.ENVDEVNAME)
                || StringHelper.equals(env, Constants.ENVPRONAME)
                || StringHelper.equals(env, Constants.ENVPRONAME_TEST)
        )) {
            PrintLogUtil.printErr("env must in [%s,%s,%s,%s,%s,%s,%s]", Constants.ENVLOCALNAME,
                    Constants.ENVDEVNAME, Constants.ENVPRONAME,Constants.ENVPRONAME_TEST, "appName");
            return  false;
        }
        boolean flag = isDevEnv(env);
        if (flag == false) {
            flag = isProEnv(env);
        }
        if (flag == false) {
            String evnStr = "dev:" + getDevEnv().toString() + ";pro:" + getProEnv().toString();
            PrintLogUtil.printErr("env must in [%s]", evnStr, "appName");
        }
        return false;
    }
}
