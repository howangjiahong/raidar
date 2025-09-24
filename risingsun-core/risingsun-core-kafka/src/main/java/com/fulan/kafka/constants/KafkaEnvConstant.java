package com.fulan.kafka.constants;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import java.util.ArrayList;
import java.util.List;

public final class KafkaEnvConstant {

    //服务类型标识
    public static final String SERVER_TYPE_KEY = "server.TYPE";
    //各个环境
    public static final String LOCAL = "local";
    public static final String DEV = "dev";
    public static final String PRO = "pro";
    public static final String AUTO_OFFSET_RESET_SMALL = "earliest";
    public static final String AUTO_OFFSET_RESET_LARGE = "latest";
    //消费组
    public final static String TOPIC="k_topicid";
    public final static String GROUPID="k_groupId";
    public final static String PARTITION="k_partitionid";
    public final static String OFFSET="k_offset";
    public final static String START_OFFSET="k_start_offset";
    public final static String END_OFFSET="k_end_offset";
    //异步模式
    public final static String RUN_MODEL_ASYNC="async";
    //同步模式
    public final static String RUN_MODEL_SYNC="sync";
    //异常topic前缀
    public final static String PROFIX_EXBS_TOPIC="BIGDATA_ZHLP_EXBS_";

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
            PrintLogUtil.printErr("env must in [%s,%s,%s,%s,%s,%s]", Constants.ENVLOCALNAME,
                    Constants.ENVDEVNAME, Constants.ENVPRONAME, "appName");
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
